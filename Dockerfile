FROM python:3.12-alpine
WORKDIR /app
COPY requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r requirements.txt
COPY emulator.py /app/emulator.py
RUN adduser -D -u 10001 app && mkdir /data && chown app:app /data
USER app
ENV PAYMENT_DB=/data/payments.sqlite3
ENV PAYMENT_BIND=0.0.0.0
EXPOSE 8090
CMD ["python", "-u", "emulator.py"]
