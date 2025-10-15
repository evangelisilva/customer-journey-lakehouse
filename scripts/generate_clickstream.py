
## scripts/generate_clickstream.pyy

 #!/usr/bin/env python
import os, json, time, random, argparse, uuid
from datetime import datetime, timezone

def event():
     return {
         "event_id": str(uuid.uuid4()),
         "event_ts": datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z"),
         "session_id": str(uuid.uuid4())[:8],
         "user_id": f"u{random.randint(1,1000)}",
         "product_id": f"p{random.randint(1,500)}",
         "event_type": random.choice(["view","view","view","add_to_cart","purchase"]),
         "price": round(random.uniform(5, 300), 2),
         "device": random.choice(["web","ios","android"]),
         "country": random.choice(["US","CA","GB","DE","IN"]),
    }

def to_dir(path, rate):
     import time, os, json
     os.makedirs(path, exist_ok=True)
     i = 0
     while True:
         ts = int(time.time())
         fn = os.path.join(path, f"web_events_{ts}_{i}.jsonl")
         with open(fn, "w") as f:
             for _ in range(rate):            # write one second of events
                 f.write(json.dumps(event()) + "\n")
         i += 1
         time.sleep(1)

if __name__ == "__main__":
     ap = argparse.ArgumentParser()
     ap.add_argument("--mode", choices=["file","kafka"], default="file")
     # directory for file-mode streaming (Spark watches for new files here)
     ap.add_argument("--outdir", default="./data/raw/web_events")
     ap.add_argument("--topic", default=os.getenv("KAFKA_TOPIC_WEB_EVENTS","web_events"))
     ap.add_argument("--bootstrap", default=os.getenv("KAFKA_BOOTSTRAP_SERVERS","localhost:9092"))
     ap.add_argument("--rate", type=int, default=10)
 
     args = ap.parse_args()
 
     if args.mode == "kafka":
         from kafka import KafkaProducer
         prod = KafkaProducer(bootstrap_servers=args.bootstrap,
                              value_serializer=lambda v: json.dumps(v).encode())
         while True:
             prod.send(args.topic, event()); prod.flush()
             time.sleep(1/max(args.rate,1))
     else:
         # write a *new* .jsonl file every second with <rate> events
         to_dir(args.outdir, args.rate)
