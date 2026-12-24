import asyncio
import logging
import aiohttp
from aiohttp_socks import ProxyConnector
from python_socks.async_.asyncio import Proxy
from os import path, remove
from glob import glob
from config.config import Config
from repositories.proxy_repository import ProxyRepository

# Реальный IP дата-центра Telegram - именно к таким адресам подключаются MTProto-клиенты
# (Telethon и т.п.), в отличие от обычного HTTPS до telegram.org.
TELEGRAM_DC_HOST = "149.154.167.51"
TELEGRAM_DC_PORT = 443

class ProxyService:

    @staticmethod
    async def check_mtproto(proxy_url: str, timeout: int = 10) -> bool:
        """Проверяет, пропускает ли прокси голый TCP до дата-центра Telegram.
        Обычная HTTPS-проверка (check_proxy) этого не гарантирует - многие прокси
        режут именно IP Telegram, оставаясь при этом рабочими для обычных сайтов."""
        sock = None
        try:
            proxy = Proxy.from_url(proxy_url)
            sock = await asyncio.wait_for(
                proxy.connect(dest_host=TELEGRAM_DC_HOST, dest_port=TELEGRAM_DC_PORT),
                timeout=timeout,
            )
            return True
        except Exception:
            return False
        finally:
            if sock is not None:
                sock.close()

    # @staticmethod
    # async def check_proxy(proxy_url: str) -> bool:
    #     """Универсально проверяет доступность Telegram API через HTTP или SOCKS5."""
    #     try:
    #         timeout = aiohttp.ClientTimeout(total=Config.TIME_OF_CHECKING_PROXY_SECONDS)
    #         headers = {
    #             "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"
    #         }
    #         # Если это SOCKS5, используем коннектор ProxyConnector
    #         if proxy_url.startswith("socks5://"):
    #             connector = ProxyConnector.from_url(proxy_url)
    #             async with aiohttp.ClientSession(connector=connector, timeout=timeout, headers=headers) as session:
    #                 async with session.get("https://telegram.org", allow_redirects=False) as resp:
    #                     return resp.status in [200, 404]
    #
    #         # If это обычный HTTP/HTTPS прокси, передаем его напрямую в аргумент proxy
    #         else:
    #             async with aiohttp.ClientSession(timeout=timeout, headers=headers) as session:
    #                 async with session.get("https://telegram.org", proxy=proxy_url, allow_redirects=False) as resp:
    #                     return resp.status in [200, 404]
    #     except Exception:
    #         return False

    @staticmethod
    async def check_proxy(proxy_url: str) -> bool:
        """Проверяет доступность именно Telegram Bot API через HTTP или SOCKS5."""
        # Собираем URL безопасно через конкатенацию
        test_url = "https://" + f"api.telegram.org/bot{Config.BOT_TOKEN}/getMe"
        try:
            timeout = aiohttp.ClientTimeout(Config.TIME_OF_CHECKING_PROXY_SECONDS)
            if proxy_url.startswith("socks5://"):
                # rdns=True заставляет прокси самого резолвить DNS (аналог socks5h:// в curl)
                connector = ProxyConnector.from_url(proxy_url, rdns=True)
                async with aiohttp.ClientSession(connector=connector, timeout=timeout) as session:
                    async with session.get(test_url) as resp:
                        return resp.status == 200
            else:
                async with aiohttp.ClientSession(timeout=timeout) as session:
                    async with session.get(test_url, proxy=proxy_url) as resp:
                        return resp.status == 200
        except Exception:
            return False

    @classmethod
    async def download_proxies_from_web(cls) -> list[str]:
        """
        Скачивает списки прокси из GitHub/CDN.
        Делает до 3 попыток скачать каждый файл. Склеивает с правильным протоколом.
        """
        urls_to_scrape = {
            "http://": "https://cdn.jsdelivr.net/gh/proxyscrape/free-proxy-list@main/proxies/protocols/http/data.txt",
            "socks5://": "https://cdn.jsdelivr.net/gh/proxyscrape/free-proxy-list@main/proxies/protocols/socks5/data.txt"
        }

        discovered_urls = []
        timeout = aiohttp.ClientTimeout(total=20)

        async with aiohttp.ClientSession(timeout=timeout) as session:
            for protocol, web_url in urls_to_scrape.items():
                success = False
                # Пытаемся скачать конкретный файл до 3 раз подряд
                for attempt in range(1, 4):
                    try:
                        logging.info(f"Скачиваю прокси с веба (Попытка {attempt}/3): {web_url}")
                        async with session.get(web_url) as resp:
                            if resp.status == 200:
                                text_data = await resp.text()
                                lines = text_data.splitlines()
                                for line in lines:
                                    proxy_url = line.strip()
                                    if proxy_url and "://" in proxy_url:
                                        discovered_urls.append(proxy_url)

                                logging.info(f"Успешно скачано {len(lines)} строк для протокола {protocol}")
                                success = True
                                break  # Выходим из цикла попыток, так как успешно скачали
                    except Exception as e:
                        logging.warning(f"Ошибка при скачивании прокси (Попытка {attempt}): {e}")
                        await asyncio.sleep(2)  # Пауза между попытками
                if not success:
                    # Если после 3 попыток один из файлов не скачался, выбрасываем ошибку
                    raise RuntimeError(f"Не удалось скачать список прокси по ссылке: {web_url}")
        return list(set(discovered_urls))  # Возвращаем список без дубликатов

    @classmethod
    async def find_working_proxy_local_scrape(cls) -> list[str]:
        """Главная точка входа: координирует процесс парсинга папки."""
        search_pattern = path.join(Config.FOLDER_PATH, "*.txt")
        file_paths = glob(search_pattern)

        if not file_paths:
            logging.info(f"Папка '{Config.FOLDER_PATH}' пуста. Нет файлов для парсинга.")
            return []

        logging.info(f"Обнаружено файлов для обработки: {len(file_paths)}")

        # Создаем общую очередь для связи воркеров и потребителя базы данных
        queue = asyncio.Queue()
        working_proxies = []

        # 1. Запускаем фонового потребителя для записи батчей в БД
        saver_task = asyncio.create_task(cls.db_saver_consumer(queue, working_proxies))

        # 2. Обрабатываем каждый файл
        for file_path in file_paths:
            await cls._process_single_file(file_path, queue)

        # 3. Завершаем работу: посылаем сигнал стопа и ждем окончания записи
        await queue.put(None)
        await saver_task

        return working_proxies

    @classmethod
    async def _process_single_file(cls, file_path: str, queue: asyncio.Queue) -> None:
        """Отвечает только за чтение одного файла, фильтрацию и запуск параллельной проверки."""
        logging.info(f"Начинаю обработку файла: {file_path}")
        try:
            with open(file_path, "r", encoding="utf-8") as file:
                lines = file.readlines()

            logging.info(f"Успешно прочитано {len(lines)} строк из {path.basename(file_path)}")

            # Фильтруем строки и убираем дубликаты
            raw_urls = {
                url for line in lines
                if
                (url := line.strip()) and not url.startswith("#") and "://" in url and not url.startswith("socks4://")}

            # Запускаем параллельную проверку пулом в 20 одновременных запросов
            semaphore = asyncio.Semaphore(20)
            tasks = [cls.worker(url, semaphore, queue) for url in raw_urls]
            await asyncio.gather(*tasks)

            remove(file_path)
            logging.info(f"Файл {file_path} успешно обработан и удален.")

        except Exception as e:
            logging.error(f"Ошибка при обработке файла {file_path}: {e}")

    @staticmethod
    async def worker(url: str, semaphore: asyncio.Semaphore, queue: asyncio.Queue) -> None:
        """Отвечает за проверку одного конкретного прокси и отправку его в очередь."""
        async with semaphore:
            if await ProxyService.check_proxy(url):
                logging.info(f"Рабочий прокси найден: {url}")
                queue.put_nowait(url)

    @staticmethod
    async def db_saver_consumer(queue: asyncio.Queue, working_proxies: list[str]) -> None:
        """Фоновый метод: слушает очередь и сохраняет прокси батчами по 10 штук в БД."""
        batch = []
        while True:
            try:
                proxy_url = await queue.get()
                # Сигнал завершения (poison pill)
                if proxy_url is None:
                    if batch:
                        await ProxyRepository.save_working_proxies(batch)
                    queue.task_done()
                    break

                batch.append(proxy_url)
                working_proxies.append(proxy_url)
                # Запись батча при накоплении 10 штук
                if len(batch) >= 10:
                    logging.info(f"Накоплен батч из {len(batch)} прокси. Сохраняю в БД...")
                    await ProxyRepository.save_working_proxies(batch)
                    batch.clear()

                queue.task_done()
            except Exception as e:
                logging.error(f"Ошибка в фоновом сохранителе БД: {e}")














