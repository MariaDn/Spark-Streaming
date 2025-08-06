FROM python:3.10-slim

WORKDIR /app

# Встановлюємо залежності
RUN pip install requests kafka-python

# Копіюємо генератор
COPY generator.py .

# Запуск скрипта
CMD ["python", "generator.py"]
