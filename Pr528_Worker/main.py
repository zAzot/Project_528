import asyncio
import socket
import aiohttp
import subprocess
import re
from helpers import logger, wait_for_services, config
from routers.basic import create_app
from database import get_connection_pool

def is_port_in_use(port: int) -> bool:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        try:
            s.bind(('0.0.0.0', port))
            s.close()
            return False
        except OSError:
            return True

def get_docker_occupied_ports():
    occupied = set()
    try:
        result = subprocess.run(['docker', 'ps', '--format', '{{.Ports}}'], capture_output=True, text=True, timeout=2)
        if result.returncode == 0:
            for line in result.stdout.splitlines():
                matches = re.findall(r'0\.0\.0\.0:(\d+)', line)
                matches += re.findall(r':::(?:(\d+))', line)
                for port in matches:
                    occupied.add(int(port))
    except Exception as e:
        logger.log(f"Не вдалося отримати список портів Docker: {e}", "WARN")
    return occupied

async def register_with_broker_async(broker_url: str, port: int):
    try:
        async with aiohttp.ClientSession() as session:
            async with session.post(f"{broker_url}/worker/register", json={"port": port, "Type": "worker"}, timeout=2) as resp:
                if resp.status == 200:
                    logger.log(f"Успішна реєстрація в брокері на {broker_url} з портом {port}", "INFO")
                else:
                    logger.log(f"Помилка реєстрації в брокері: статус {resp.status}", "WARN")
    except Exception as e:
        logger.log(f"Не вдалося зареєструватися в брокері: {e}", "WARN")

async def find_and_register_broker(port: int):
    broker_candidates = ['127.0.0.1', 'localhost', 'host.docker.internal']
    s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        s.connect(('8.8.8.8', 80))
        local_ip = s.getsockname()[0]
        broker_candidates.append(local_ip)
    except Exception:
        pass
    finally:
        s.close()
    for candidate in broker_candidates:
        try:
            test_url = f"http://{candidate}:8000/healthcheck"
            async with aiohttp.ClientSession() as session:
                async with session.get(test_url, timeout=1) as resp:
                    if resp.status == 200:
                        data = await resp.json()
                        if data.get("Type") == "broker":
                            broker_url = f"http://{candidate}:8000"
                            await register_with_broker_async(broker_url, port)
                            return
        except Exception:
            continue
    logger.log("Брокер не знайдено (порт 8000). Реєстрацію пропущено.", "WARN")

if __name__ == "__main__":
    base_port = 8001
    port = base_port
    docker_ports = get_docker_occupied_ports()
    while True:
        if is_port_in_use(port):
            logger.log(f"Порт {port} зайнятий іншим процесом, перевіряю наступний", "WARN")
            port += 1
            continue
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        try:
            sock.bind(('0.0.0.0', port))
            sock.close()
            if port in docker_ports:
                logger.log(f"Порт {port} зайнятий контейнером Docker, перевіряю наступний", "WARN")
                port += 1
                continue
            break
        except OSError:
            port += 1
            if port > base_port + 100:
                logger.log(f"Не вдалося знайти вільний порт після {base_port + 100} спроб", "ERROR")
                raise RuntimeError("No free port available")
    if port != base_port:
        logger.log(f"Порт {base_port} зайнятий, використовується порт {port}", "WARN")
    logger.log(f"Запуск FastAPI сервера на http://localhost:{port}", "INFO")
    app = create_app()
    asyncio.run(find_and_register_broker(port))
    try:
        import uvicorn
        uvicorn.run(app, host="0.0.0.0", port=port, reload=False)
    except KeyboardInterrupt:
        logger.log("Отримано сигнал завершення роботи", "INFO")
    finally:
        pool_to_close = get_connection_pool()
        if pool_to_close:
            try:
                pool_to_close.closeall()
            except Exception:
                pass
        logger.log("Програма завершена", "INFO")
