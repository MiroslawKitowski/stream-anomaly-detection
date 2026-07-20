# Wykrywanie anomalii w strumieniach danych IoT

Projekt demonstracyjny przetwarzania strumieniowego w czasie rzeczywistym
z wykorzystaniem Redpanda (Kafka-compatible) oraz Pythona.

## Wymagania
- Python 3.10+
- Docker + Docker Compose

## Uruchomienie
1. Start brokera:
   docker compose up -d

2. Generator danych:
   python app.py produce --rate 1 --sensors 2 --anomaly-every 5

3. Detektor anomalii:
   python app.py detect --window 10 --method threshold

Zatrzymanie programów: Ctrl + C
Zatrzymanie brokera: docker compose down

