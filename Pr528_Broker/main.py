import asyncio
import aiohttp
import socket
import sys
import os
import time
import psutil
from typing import Dict, List, Any, Optional
from ipaddress import ip_network
from fastapi import FastAPI, Request, Response, HTTPException
from fastapi.responses import JSONResponse
import uvicorn
from collections import deque

app = FastAPI()

class DockerBroker:
    def __init__(self):
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        try:
            s.connect(('8.8.8.8', 80))
            self.local_ip = s.getsockname()[0]
        except Exception:
            self.local_ip = '127.0.0.1'
        finally:
            s.close()
        self.network_data: Dict[str, Dict[str, Any]] = {}
        self.workers_pool: Dict[str, Dict[str, Any]] = {}
        self.active_requests: Dict[str, int] = {}
        self.discovery_time: Dict[str, float] = {}
        self.request_queue: deque = deque()
        self.proxy_active = False
        self.main_db_found = False
        self.queue_db_found = False
        self.worker_found = False
        self.other_brokers_found = 0
        self.workers_list: List[str] = []
        self.last_worker_index = -1
        self.my_address = f"{self.local_ip}:8000"

    async def check_local_endpoints(self):
        for port, expected_type in [(8001, "worker"), (8002, "main-db"), (8003, "queue-db")]:
            url = f"http://127.0.0.1:{port}/healthcheck"
            try:
                async with aiohttp.ClientSession() as session:
                    async with session.get(url, timeout=0.5) as resp:
                        if resp.status == 200:
                            data = await resp.json()
                            self._update_node_data(f"127.0.0.1:{port}", data, "127.0.0.1", port)
            except Exception:
                pass

    async def check_node_worker(self, ip: str):
        url = f"http://{ip}:8001/healthcheck"
        try:
            async with aiohttp.ClientSession() as session:
                async with session.get(url, timeout=0.5) as resp:
                    if resp.status == 200:
                        data = await resp.json()
                        self._update_node_data(f"{ip}:8001", data, ip, 8001)
        except Exception:
            pass

    async def check_node_main_db(self, ip: str):
        url = f"http://{ip}:8002/healthcheck"
        try:
            async with aiohttp.ClientSession() as session:
                async with session.get(url, timeout=0.5) as resp:
                    if resp.status == 200:
                        data = await resp.json()
                        self._update_node_data(f"{ip}:8002", data, ip, 8002)
        except Exception:
            pass

    async def check_node_queue_db(self, ip: str):
        url = f"http://{ip}:8003/healthcheck"
        try:
            async with aiohttp.ClientSession() as session:
                async with session.get(url, timeout=0.5) as resp:
                    if resp.status == 200:
                        data = await resp.json()
                        self._update_node_data(f"{ip}:8003", data, ip, 8003)
        except Exception:
            pass

    async def check_node_broker(self, ip: str):
        if ip == self.local_ip or ip == "127.0.0.1":
            return
        url = f"http://{ip}:8000/healthcheck"
        try:
            async with aiohttp.ClientSession() as session:
                async with session.get(url, timeout=0.5) as resp:
                    if resp.status == 200:
                        data = await resp.json()
                        if data.get("Type") == "broker":
                            self.other_brokers_found += 1
                            print(f"[WARN] Знайдено іншого брокера на {ip}:8000")
                            self._update_node_data(f"{ip}:8000", data, ip, 8000)
        except Exception:
            pass

    async def scan_network_and_collect_data(self, immediate=False):
        try:
            await self.check_local_endpoints()
            subnet = '.'.join(self.local_ip.split('.')[:-1]) + '.0/24'
            network = ip_network(subnet, strict=False)
            tasks = []
            self.other_brokers_found = 0
            for ip in network.hosts():
                if str(ip) == self.local_ip:
                    continue
                tasks.append(self.check_node_worker(str(ip)))
                tasks.append(self.check_node_main_db(str(ip)))
                tasks.append(self.check_node_queue_db(str(ip)))
                tasks.append(self.check_node_broker(str(ip)))
            await asyncio.gather(*tasks)
        except Exception as e:
            print(f"[ERROR] Помилка сканування мережі: {e}")
        self._display_results_table()
        total_workers = len(self.workers_pool)
        total_main_db = sum(1 for addr, data in self.network_data.items() if data.get("Type") == "main-db")
        total_queue_db = sum(1 for addr, data in self.network_data.items() if data.get("Type") == "queue-db")
        if total_workers == 0:
            print(f"[ERROR] Не знайдено жодного запущеного контейнера worker")
            self.worker_found = False
        else:
            self.worker_found = True
        if total_main_db == 0:
            print(f"[ERROR] Не знайдено жодного контейнера main-db")
            self.main_db_found = False
        elif total_main_db > 1:
            print(f"[ERROR] Виявлено більше одного контейнера main-db: {total_main_db}")
            self.main_db_found = False
        else:
            self.main_db_found = True
        if total_queue_db == 0:
            print(f"[ERROR] Не знайдено жодного контейнера queue-db")
            self.queue_db_found = False
        elif total_queue_db > 1:
            print(f"[ERROR] Виявлено більше одного контейнера queue-db: {total_queue_db}")
            self.queue_db_found = False
        else:
            self.queue_db_found = True
        if self.main_db_found and self.queue_db_found and self.worker_found and len(self.workers_pool) > 0:
            self.proxy_active = True
            print(f"[INFO] Статус сервера: АКТИВНИЙ")
        else:
            self.proxy_active = False
            if not immediate:
                print(f"[WARN] Проксі-режим не активовано. main-db: {self.main_db_found}, queue-db: {self.queue_db_found}, worker: {self.worker_found}, пул worker: {len(self.workers_pool)}")

    def _update_node_data(self, address: str, data: dict, ip: str, port: int):
        if address == self.my_address:
            return
        self.network_data[address] = data
        if address not in self.discovery_time:
            self.discovery_time[address] = time.time()
        if data.get("Type") == "worker":
            worker_key = f"{ip}:{port}"
            if worker_key not in self.workers_pool:
                self.workers_pool[worker_key] = {
                    "ip": ip,
                    "port": port,
                    "cpu": data.get("cpu", "000"),
                    "ram": data.get("ram", "000"),
                    "gpu": data.get("gpu", "000")
                }
                self.active_requests[worker_key] = 0
            else:
                self.workers_pool[worker_key]["cpu"] = data.get("cpu", "000")
                self.workers_pool[worker_key]["ram"] = data.get("ram", "000")
                self.workers_pool[worker_key]["gpu"] = data.get("gpu", "000")

    def _display_results_table(self):
        os.system('cls' if os.name == 'nt' else 'clear')
        current_time = time.time()
        print(f"[INFO] Результати збору даних (оновлено {time.strftime('%Y-%m-%d %H:%M:%S')}):")
        print(f"{'Адреса':20} {'Тип':8} {'CPU':4} {'RAM':4} {'GPU':4} {'Час виявлення':20} {'Навантаження':12}")
        for address, data in self.network_data.items():
            if address == self.my_address:
                continue
            node_type = data.get("Type", "unknown")
            if node_type == "worker":
                cpu = data.get("cpu", "---")
                ram = data.get("ram", "---")
                gpu = data.get("gpu", "---")
                ip_part = address.split(":")[0]
                port_part = address.split(":")[1]
                worker_key = f"{ip_part}:{port_part}"
                load = str(self.active_requests.get(worker_key, 0))
            elif node_type in ("main-db", "queue-db", "broker"):
                cpu = ram = gpu = "-"
                load = "-"
            else:
                cpu = data.get("cpu", "???")
                ram = data.get("ram", "???")
                gpu = data.get("gpu", "???")
                load = "-"
            disc_time = self.discovery_time.get(address, current_time)
            time_str = time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(disc_time))
            print(f"{address:20} {node_type:8} {cpu:>4} {ram:>4} {gpu:>4} {time_str:20} {load:>12}")
        if self.other_brokers_found > 0:
            print(f"[WARN] Виявлено інших брокерів у мережі: {self.other_brokers_found}")

    async def _get_least_loaded_worker(self) -> Optional[str]:
        if not self.workers_pool:
            return None
        self.workers_list = [key for key in self.workers_pool if self.active_requests.get(key, 0) < 500]
        if not self.workers_list:
            return None
        self.last_worker_index = (self.last_worker_index + 1) % len(self.workers_list)
        return self.workers_list[self.last_worker_index]

    async def forward_request(self, request: Request, worker_key: str) -> Response:
        worker_ip = self.workers_pool[worker_key]["ip"]
        worker_port = self.workers_pool[worker_key]["port"]
        worker_url = f"http://{worker_ip}:{worker_port}{request.url.path}"
        if request.url.query:
            worker_url += f"?{request.url.query}"
        body = await request.body()
        headers = dict(request.headers)
        headers["X-Forwarded-For"] = request.client.host if request.client else "unknown"
        headers.pop("host", None)
        try:
            async with aiohttp.ClientSession() as session:
                async with session.request(
                    method=request.method,
                    url=worker_url,
                    headers=headers,
                    data=body,
                    timeout=aiohttp.ClientTimeout(total=30)
                ) as response:
                    response_body = await response.read()
                    return Response(
                        content=response_body,
                        status_code=response.status,
                        headers=dict(response.headers)
                    )
        except Exception as e:
            print(f"[ERROR] Помилка переадресації до {worker_ip}:{worker_port}: {e}")
            raise HTTPException(status_code=502, detail=f"Worker недоступний: {str(e)}")

    async def process_request(self, request: Request) -> Response:
        if not self.proxy_active:
            raise HTTPException(status_code=503, detail="Проксі-режим не активовано. Відсутні необхідні сервіси")
        while True:
            worker_key = await self._get_least_loaded_worker()
            if not worker_key:
                queue_event = asyncio.Event()
                self.request_queue.append((request, queue_event))
                await queue_event.wait()
                continue
            self.active_requests[worker_key] += 1
            try:
                response = await self.forward_request(request, worker_key)
                self.active_requests[worker_key] -= 1
                if self.request_queue and self.active_requests[worker_key] < 500:
                    next_request, next_event = self.request_queue.popleft()
                    next_event.set()
                return response
            except Exception:
                self.active_requests[worker_key] -= 1
                if len(self.workers_pool) > 1:
                    continue
                raise HTTPException(status_code=502, detail="Всі worker недоступні")

    async def register_worker(self, ip: str, port: int, data: dict):
        address = f"{ip}:{port}"
        self._update_node_data(address, data, ip, port)

    async def healthcheck_worker(self, worker_key: str) -> bool:
        if worker_key not in self.workers_pool:
            return False
        ip = self.workers_pool[worker_key]["ip"]
        port = self.workers_pool[worker_key]["port"]
        url = f"http://{ip}:{port}/healthcheck"
        try:
            async with aiohttp.ClientSession() as session:
                async with session.get(url, timeout=2) as resp:
                    if resp.status == 200:
                        data = await resp.json()
                        address = f"{ip}:{port}"
                        self._update_node_data(address, data, ip, port)
                        return True
        except Exception:
            pass
        if worker_key in self.workers_pool:
            del self.workers_pool[worker_key]
            if worker_key in self.active_requests:
                del self.active_requests[worker_key]
        if f"{ip}:{port}" in self.network_data:
            del self.network_data[f"{ip}:{port}"]
        return False

broker = DockerBroker()

@app.get("/healthcheck")
async def healthcheck():
    cpu_load = psutil.cpu_percent(interval=0.1)
    ram_load = psutil.virtual_memory().percent
    gpu_load = 0
    return {
        "Type": "broker",
        "cpu": f"{int(cpu_load):03d}",
        "ram": f"{int(ram_load):03d}",
        "gpu": f"{int(gpu_load):03d}"
    }

@app.post("/worker/register")
async def register_worker(request: Request):
    try:
        data = await request.json()
        client_ip = request.client.host if request.client else "unknown"
        port = data.get("port")
        if not port:
            raise HTTPException(status_code=400, detail="Port is required")
        print(f"[INFO] Отримано реєстрацію воркера: {client_ip}:{port}")
        await broker.register_worker(client_ip, port, data)
        asyncio.create_task(broker.scan_network_and_collect_data(immediate=True))
        return JSONResponse({
            "status": "registered",
            "ip": client_ip,
            "port": port
        })
    except Exception as e:
        print(f"[ERROR] Помилка реєстрації: {e}")
        raise HTTPException(status_code=400, detail=str(e))

@app.get("/workers")
async def get_workers():
    workers_list = []
    for worker_key, data in broker.workers_pool.items():
        workers_list.append({
            "ip": data["ip"],
            "port": data["port"],
            "cpu": data["cpu"],
            "ram": data["ram"],
            "gpu": data["gpu"],
            "active_requests": broker.active_requests.get(worker_key, 0)
        })
    main_db_list = []
    queue_db_list = []
    for address, data in broker.network_data.items():
        if data.get("Type") == "main-db":
            main_db_list.append({"address": address, "type": "main-db"})
        elif data.get("Type") == "queue-db":
            queue_db_list.append({"address": address, "type": "queue-db"})
    return JSONResponse({
        "workers": workers_list,
        "main_db": main_db_list,
        "queue_db": queue_db_list,
        "error": None
    })

@app.api_route("/{path:path}", methods=["GET", "POST", "PUT", "DELETE", "PATCH", "HEAD", "OPTIONS"])
async def catch_all(request: Request, path: str):
    if path.startswith("proxy"):
        if path == "proxy/status":
            workers_status = {}
            for worker_key, data in broker.workers_pool.items():
                workers_status[worker_key] = {
                    "active_requests": broker.active_requests.get(worker_key, 0),
                    "max_requests": 500,
                    "port": data["port"],
                    "cpu": data["cpu"],
                    "ram": data["ram"]
                }
            return JSONResponse({
                "proxy_active": broker.proxy_active,
                "workers": workers_status,
                "queue_length": len(broker.request_queue),
                "main_db_found": broker.main_db_found,
                "queue_db_found": broker.queue_db_found,
                "worker_found": broker.worker_found,
                "other_brokers_found": broker.other_brokers_found
            })
        elif path == "proxy/reload":
            await broker.scan_network_and_collect_data()
            return JSONResponse({"status": "reloaded"})
        else:
            raise HTTPException(status_code=404, detail="Endpoint not found")
    return await broker.process_request(request)

async def periodic_scan(interval_seconds: int):
    while True:
        await broker.scan_network_and_collect_data()
        await asyncio.sleep(interval_seconds)

async def periodic_healthcheck(interval_seconds: int):
    while True:
        await asyncio.sleep(interval_seconds)
        workers_to_check = list(broker.workers_pool.keys())
        for worker_key in workers_to_check:
            await broker.healthcheck_worker(worker_key)
        for address, data in list(broker.network_data.items()):
            if data.get("Type") == "main-db":
                try:
                    async with aiohttp.ClientSession() as session:
                        async with session.get(f"http://{address}/healthcheck", timeout=2) as resp:
                            if resp.status == 200:
                                new_data = await resp.json()
                                broker.network_data[address] = new_data
                except Exception:
                    if address in broker.network_data:
                        del broker.network_data[address]
            elif data.get("Type") == "queue-db":
                try:
                    async with aiohttp.ClientSession() as session:
                        async with session.get(f"http://{address}/healthcheck", timeout=2) as resp:
                            if resp.status == 200:
                                new_data = await resp.json()
                                broker.network_data[address] = new_data
                except Exception:
                    if address in broker.network_data:
                        del broker.network_data[address]

async def main():
    print(f"[INFO] Запуск брокера для сканування мережі")
    print(f"[INFO] Локальна IP адреса: {broker.local_ip}")
    await broker.scan_network_and_collect_data()
    if broker.other_brokers_found > 0:
        print(f"[ERROR] Виявлено інших брокерів у мережі: {broker.other_brokers_found}. Запуск сервера неможливий.")
        print(f"[ERROR] Будь ласка, зупиніть інші екземпляри брокера перед запуском.")
        sys.exit(1)
    print(f"[INFO] Інших брокерів не виявлено. Запуск дозволено.")
    print(f"[INFO] Запуск HTTP сервера на порту 8000 (healthcheck доступний одразу)")
    config = uvicorn.Config(app, host="0.0.0.0", port=8000, log_level="warning")
    server = uvicorn.Server(config)
    asyncio.create_task(periodic_scan(30))
    asyncio.create_task(periodic_healthcheck(10))
    await server.serve()

if __name__ == "__main__":
    asyncio.run(main())