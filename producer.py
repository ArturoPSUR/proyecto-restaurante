import json
import random
import time
import uuid
from datetime import datetime, timezone

from confluent_kafka import Producer

BOOTSTRAP = "localhost:9094"
T_ORDERS = "restaurant-orders"
T_KITCHEN = "kitchen-events"
T_PAYMENTS = "restaurant-payments"

producer = Producer({
    "bootstrap.servers": BOOTSTRAP,
    "client.id": "restaurant-simulator",
    "acks": "all",                 # espera confirmación de las réplicas
    "enable.idempotence": True,    # evita duplicados por reintentos
    "linger.ms": 20,               # micro-batching
})

MENU = {
    "Pizza Margarita": ("PIZZA", 11.50),
    "Pizza Cuatro Quesos": ("PIZZA", 13.00),
    "Hamburguesa Clásica": ("BURGER", 10.00),
    "Hamburguesa BBQ": ("BURGER", 12.50),
    "Ensalada César": ("SALAD", 8.50),
    "Pasta Carbonara": ("PASTA", 11.00),
    "Tarta de Queso": ("DESSERT", 5.50),
}
STAGES = ["RECEIVED", "PREPARING", "READY", "DELIVERED"]
STATIONS = {"PIZZA": "HORNO", "BURGER": "PLANCHA", "SALAD": "FRIO",
            "PASTA": "FUEGOS", "DESSERT": "FRIO"}

active = {}   # pedidos en curso: order_id -> estado


def now():
    return datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")


def on_delivery(err, msg):
    if err:
        print(f"[ERROR] {err}")
    else:
        print(f"-> {msg.topic()} [P{msg.partition()} O{msg.offset()}]")


def send(topic, key, payload):
    producer.produce(topic, key=key.encode(), value=json.dumps(payload).encode(),
                     callback=on_delivery)


def kitchen_event(order_id, category, stage):
    send(T_KITCHEN, order_id, {
        "event_id": str(uuid.uuid4()),
        "order_id": order_id,
        "event_time": now(),
        "status": STAGES[stage],
        "station": STATIONS[category],
        "prep_seconds": 0 if stage == 0 else random.randint(30, 600),
    })


def create_order():
    order_id = str(uuid.uuid4())
    dish, (category, price) = random.choice(list(MENU.items()))
    items = random.randint(1, 4)
    channel = random.choice(["ONLINE", "SALA"])
    total = round(price * items, 2)
    send(T_ORDERS, order_id, {
        "order_id": order_id,
        "event_time": now(),
        "channel": channel,
        "customer_id": f"C-{random.randint(1, 500):04d}",
        "table_number": random.randint(1, 20) if channel == "SALA" else None,
        "dish": dish,
        "dish_category": category,
        "items_count": items,
        "total_amount": total,
    })
    kitchen_event(order_id, category, 0)
    active[order_id] = {"stage": 0, "category": category, "total": total}


def advance_order():
    order_id = random.choice(list(active))
    st = active[order_id]
    st["stage"] += 1
    if st["stage"] < len(STAGES):
        kitchen_event(order_id, st["category"], st["stage"])
    else:
        send(T_PAYMENTS, order_id, {
            "payment_id": str(uuid.uuid4()),
            "order_id": order_id,
            "event_time": now(),
            "method": random.choice(["CARD", "CASH", "BIZUM"]),
            "amount": st["total"],
            "tip": round(random.choice([0, 0, 1, 2, 3]), 2),
            "status": "DECLINED" if random.random() < 0.05 else "APPROVED",
        })
        del active[order_id]


try:
    print("Simulador en marcha. Ctrl+C para parar.")
    while True:
        if not active or random.random() < 0.45:
            create_order()
        else:
            advance_order()
        producer.poll(0)
        time.sleep(random.uniform(0.3, 1.5))
except KeyboardInterrupt:
    print("Parando...")
finally:
    producer.flush()