FROM python:3.11-slim

WORKDIR /app

# Ensure networking tools exist for Containernet (ip, tc, ping)
RUN apt-get update \
	&& apt-get install -y --no-install-recommends iproute2 iputils-ping net-tools \
	&& rm -rf /var/lib/apt/lists/*
ENV PATH="/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY . .

EXPOSE 8000

CMD ["gunicorn", "--workers", "3", "--bind", "0.0.0.0:8000", "python_flask:app"]
