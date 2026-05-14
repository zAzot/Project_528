import asyncio
import psutil
import json

POSTGRES_HOST = "127.0.0.1"
POSTGRES_PORT = 5432
PROXY_PORT = 8002

async def handle_http_request(reader, writer, first_chunk):
    try:
        request_data = first_chunk
        while not request_data.endswith(b'\r\n\r\n') and len(request_data) < 8192:
            chunk = await reader.read(1024)
            if not chunk:
                break
            request_data += chunk

        first_line = request_data.split(b'\r\n')[0] if b'\r\n' in request_data else b''
        parts = first_line.split(b' ')
        if len(parts) >= 2:
            method = parts[0]
            raw_path = parts[1].decode()
            path = raw_path.split('?')[0]

            if method == b'GET' and path == '/healthcheck':
                print("Healthcheck request received, preparing response...")
                cpu_load = psutil.cpu_percent(interval=0.1)
                ram_load = psutil.virtual_memory().percent
                body = json.dumps({
                    "Type": "main-db",
                    "cpu": f"{int(cpu_load):03d}",
                    "ram": f"{int(ram_load):03d}",
                    "gpu": "000"
                }).encode()
                content_length = len(body)
                response = (
                    b"HTTP/1.1 200 OK\r\n"
                    b"Content-Type: application/json\r\n"
                    b"Content-Length: " + str(content_length).encode() + b"\r\n"
                    b"\r\n"
                ) + body
                writer.write(response)
                await writer.drain()
                print(f"Healthcheck response sent (CPU: {cpu_load}%, RAM: {ram_load}%)")
                writer.close()
                await writer.wait_closed()
                return

        print(f"Unhandled request: {method} {path if 'path' in locals() else raw_path}")
        writer.write(b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
        await writer.drain()
    except Exception as e:
        print(f"Error in handle_http_request: {e}")
    finally:
        try:
            writer.close()
            await writer.wait_closed()
        except:
            pass

async def proxy_to_postgres(reader, writer, first_chunk):
    pg_reader = None
    pg_writer = None
    try:
        pg_reader, pg_writer = await asyncio.open_connection(POSTGRES_HOST, POSTGRES_PORT)
        pg_writer.write(first_chunk)
        await pg_writer.drain()

        async def pipe(src, dst):
            try:
                while True:
                    data = await src.read(8192)
                    if not data:
                        break
                    dst.write(data)
                    await dst.drain()
            except (ConnectionResetError, BrokenPipeError, asyncio.CancelledError):
                pass
            finally:
                try:
                    dst.close()
                except:
                    pass

        await asyncio.gather(
            pipe(reader, pg_writer),
            pipe(pg_reader, writer),
            return_exceptions=True
        )
    except Exception as e:
        print(f"Proxy error: {e}")
    finally:
        try:
            writer.close()
        except:
            pass
        try:
            if pg_writer:
                pg_writer.close()
        except:
            pass

async def tcp_handler(reader, writer):
    try:
        first_chunk = await reader.read(16)
        if not first_chunk:
            writer.close()
            return

        is_http = False
        http_methods = (b'GET ', b'POST ', b'PUT ', b'DELETE ', b'HEAD ', b'OPTIONS ', b'PATCH ', b'CONNECT ')
        for method in http_methods:
            if first_chunk.startswith(method):
                is_http = True
                break

        if is_http:
            await handle_http_request(reader, writer, first_chunk)
        else:
            await proxy_to_postgres(reader, writer, first_chunk)
    except Exception as e:
        print(f"TCP handler error: {e}")
    finally:
        if not writer.is_closing():
            writer.close()

async def main():
    server = await asyncio.start_server(tcp_handler, "0.0.0.0", PROXY_PORT)
    print(f"Proxy listening on port {PROXY_PORT}")
    async with server:
        await server.serve_forever()

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("Shutting down...")