FROM python:3.10-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY . .
# El generador se podrá correr como un script.
CMD ["tail", "-f", "/dev/null"]
