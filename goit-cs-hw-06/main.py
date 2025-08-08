import asyncio
import os
import urllib.parse
import mimetypes
import pathlib
import logging
import websockets
import json
from websockets import WebSocketServerProtocol
from websockets.exceptions import ConnectionClosedOK
from http.server import HTTPServer, BaseHTTPRequestHandler
from pymongo import MongoClient
from datetime import datetime
from collections import OrderedDict



# Підключення до MongoDB
MONGO_URL =  os.getenv("MONGO_URL", "mongodb://localhost:27017")
mongo_client = MongoClient(MONGO_URL)
db = mongo_client.chat_app
messages_collection = db.messages
# Налаштування логування
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

# --- Клас для обробки HTTP-запитів ---
class HttpHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        pr_url = urllib.parse.urlparse(self.path)
        if pr_url.path == '/':
            self.send_html_file('index.html')
        elif pr_url.path == '/favicon.ico':
            self.send_response(204)  # No Content
            self.end_headers()
        else:
            filepath = pathlib.Path().joinpath(pr_url.path.lstrip('/'))
            if filepath.exists():
                self.send_static(filepath)
            else:
                self.send_html_file('error.html', 404)

    def send_html_file(self, filename, status=200):
        self.send_response(status)
        self.send_header('Content-type', 'text/html')
        self.end_headers()
        try:
            with open(filename, 'rb') as fd:
                self.wfile.write(fd.read())
        except FileNotFoundError:
            self.wfile.write(b"File not found")

    def send_static(self, filepath):
        self.send_response(200)
        mt = mimetypes.guess_type(filepath)
        if mt:
            self.send_header("Content-type", mt[0])
        else:
            self.send_header("Content-type", 'text/plain')
        self.end_headers()
        with open(filepath, 'rb') as file:
            self.wfile.write(file.read())

# --- Клас для WebSocket сервера ---
class Server:
    clients = set()

    async def register(self, ws: WebSocketServerProtocol):
        self.clients.add(ws)
        logging.info(f'{ws.remote_address} connects')

    async def unregister(self, ws: WebSocketServerProtocol):
        self.clients.remove(ws)
        logging.info(f'{ws.remote_address} disconnects')

    async def send_to_clients(self, message: str):
        if self.clients:
            clients_to_send = list(self.clients)
            tasks = [client.send(message) for client in clients_to_send]
            await asyncio.gather(*tasks, return_exceptions=True)

    async def ws_handler(self, ws: WebSocketServerProtocol):
        await self.register(ws)
        try:
            await self.distribute(ws)
        except ConnectionClosedOK:
            logging.info(f"Connection closed normally for {ws.remote_address}")
        except Exception as e:
            logging.error(f"Error during WebSocket communication: {e}")
        finally:
            await self.unregister(ws)

    async def distribute(self, ws: WebSocketServerProtocol):
        async for message in ws:
            logging.info(f"Received message: {message}")
            try:
                # 1. Розпарсити вхідне повідомлення JSON
                data = json.loads(message)

                # 2. Додати поточний час до словника і ставим його першим елементом словника - cтворюємо OrderedDict()
                ordered_data = OrderedDict()
                ordered_data['date'] = datetime.now().isoformat()

                # 2. Додаємо інші ключі зі словника data в словник ordered_data
                for key, value in data.items():
                    ordered_data[key] = value

                # 3. Зберегти оновлений словник з гарантованим порядком у MongoDB
                messages_collection.insert_one(ordered_data)

                # 4. Створити відформатоване повідомлення для надсилання клієнтам (для нашого ДЗ завдання це не потрібно, але якщо є потреба надсилати повідомлення всім користувачам - то знадобиться)
                formatted_message = f"{ordered_data['date']} - {ordered_data.get('username', 'Anonymous')}: {ordered_data.get('message', '')}"
                
                # 5. Відправити відформатоване повідомлення всім клієнтам (для нашого ДЗ завдання це не потрібно, але якщо є потреба надсилати повідомлення всім користувачам - то знадобиться)
                await self.send_to_clients(formatted_message)
                
            except json.JSONDecodeError:
                logging.warning(f"Could not decode JSON: {message}")
                # Якщо не JSON, надіслати необроблене повідомлення
                await self.send_to_clients(message)




# --- Головна асинхронна функція для запуску обох серверів ---
async def main():
    ws_server_logic = Server()

    # Налаштування HTTP-сервера
    http_host = '0.0.0.0'
    http_port = 3000
    httpd = HTTPServer((http_host, http_port), HttpHandler)

    # Налаштування WebSocket-сервера (змінено хост)
    ws_host = '0.0.0.0'  # Слухати на всіх інтерфейсах
    ws_port = 5000

    loop = asyncio.get_running_loop()

    # Запустити HTTP-сервер у фоновому потоці
    http_server_task = loop.run_in_executor(None, httpd.serve_forever)
    logging.info(f"HTTP server running on http://{http_host}:{http_port}")

    # Запустити WebSocket-сервер як асинхронне завдання
    async with websockets.serve(ws_server_logic.ws_handler, ws_host, ws_port) as ws_server:
        logging.info(f"WebSocket server running on ws://{ws_host}:{ws_port}")
        
        # Чекати, поки обидва сервери працюють
        await asyncio.gather(http_server_task, ws_server.wait_closed())


if __name__ == '__main__':
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        logging.info("\nServers are shutting down.")