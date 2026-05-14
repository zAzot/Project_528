FROM python:3.10-slim

# Встановлення робочої директорії
WORKDIR /app

# Встановлення системних залежностей для psycopg2 та збірки пакетів
RUN apt-get update && apt-get install -y \
    gcc \
    libpq-dev \
    python3-dev \
    && rm -rf /var/lib/apt/lists/*

# Копіювання файлу залежностей
COPY requirements.txt .

# Встановлення залежностей Python
RUN pip install --no-cache-dir -r requirements.txt

# Копіювання коду проекту
COPY . .

# Відкриття порту 8000
EXPOSE 8000

# Запуск додатку
CMD ["python", "main.py"]