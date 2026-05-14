import requests

def send_healthcheck():
    try:
        response = requests.get("http://localhost:8000/healthcheck")
        
        if response.status_code == 200:
            data = response.json()
            print(f"Статус сервера:")
            print(f"  CPU: {data['cpu']}%")
            print(f"  RAM: {data['ram']}%")
            print(f"  GPU: {data['gpu']}%")
        else:
            print(f"Помилка: {response.status_code}")
    except requests.exceptions.ConnectionError as e:
        print(f"Помилка підключення: {e}")

if __name__ == "__main__":
    send_healthcheck()