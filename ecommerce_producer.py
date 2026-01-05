from kafka import KafkaProducer
import json
import random
import time
from datetime import datetime
import uuid

class EcommerceProducer:
    def __init__(self):
        print("🔌 Connexion à Kafka...")
        try:
            self.producer = KafkaProducer(
                bootstrap_servers=['localhost:9092'],  # Kafka dans Docker
                value_serializer=lambda v: json.dumps(v).encode('utf-8'),
                acks='all',
                retries=3
            )
            print("✅ Connecté à Kafka (localhost:9092)")
        except Exception as e:
            print(f"❌ Erreur connexion Kafka: {e}")
            raise
        
        # Catalogues
        self.products = [f"prod_{i}" for i in range(1, 101)]
        self.users = [f"user_{i}" for i in range(1, 201)]
        self.categories = ['electronics', 'fashion', 'home', 'sports', 'books']
        self.devices = ['mobile', 'desktop', 'tablet']
    
    def generate_event(self):
        """Génère un événement aléatoire"""
        event_type = random.choices(
            ['view', 'search', 'cart', 'purchase'],
            weights=[60, 20, 15, 5]
        )[0]
        
        event = {
            'event_id': str(uuid.uuid4()),
            'event_type': event_type,
            'timestamp': datetime.now().isoformat(),
            'user_id': random.choice(self.users),
            'session_id': f"session_{random.randint(1000, 9999)}",
            'device': random.choice(self.devices)
        }
        
        if event_type in ['view', 'cart', 'purchase']:
            event['product_id'] = random.choice(self.products)
            event['category'] = random.choice(self.categories)
            event['price'] = round(random.uniform(10, 500), 2)
        
        if event_type == 'search':
            event['query'] = random.choice(['laptop', 'phone', 'shoes', 'watch', 'book'])
        
        if event_type == 'cart':
            event['quantity'] = random.randint(1, 3)
        
        if event_type == 'purchase':
            event['order_id'] = str(uuid.uuid4())
            event['payment_method'] = random.choice(['card', 'paypal', 'apple_pay'])
        
        return event
    
    def start_generation(self, events_per_second=50, duration_seconds=None):
        """Génère des événements en continu"""
        print(f"\n🚀 GÉNÉRATION DÉMARRÉE")
        print(f"📊 Débit : {events_per_second} événements/seconde")
        print(f"⏱️  Durée : {'Infinie (Ctrl+C pour arrêter)' if not duration_seconds else f'{duration_seconds}s'}")
        print("=" * 50)
        
        start_time = time.time()
        total_sent = 0
        
        try:
            while True:
                # Vérifier durée
                if duration_seconds and (time.time() - start_time) > duration_seconds:
                    break
                
                batch_start = time.time()
                
                # Générer batch d'événements
                for _ in range(events_per_second):
                    event = self.generate_event()
                    
                    # Envoyer à Kafka
                    self.producer.send('events', value=event)
                    total_sent += 1
                
                # Stats toutes les 10 secondes
                if total_sent % (events_per_second * 10) == 0:
                    elapsed = time.time() - start_time
                    rate = total_sent / elapsed
                    print(f"✓ {total_sent:,} événements | {elapsed:.1f}s | {rate:.0f} events/s")
                
                # Maintenir le débit
                batch_duration = time.time() - batch_start
                sleep_time = max(0, 1 - batch_duration)
                time.sleep(sleep_time)
        
        except KeyboardInterrupt:
            print("\n\n⏹️  Arrêt demandé...")
        
        finally:
            self.producer.flush()
            self.producer.close()
            
            elapsed = time.time() - start_time
            print(f"\n{'='*50}")
            print(f"✅ TERMINÉ")
            print(f"📊 Total événements : {total_sent:,}")
            print(f"⏱️  Durée : {elapsed:.1f} secondes")
            print(f"📈 Débit moyen : {total_sent/elapsed:.0f} events/sec")
            print(f"{'='*50}")


if __name__ == "__main__":
    producer = EcommerceProducer()
    
    # Option 1 : générer pendant 5 minutes (300 secondes)
    # producer.start_generation(events_per_second=100, duration_seconds=300)
    
    # Option 2 : générer indéfiniment (Ctrl+C pour arrêter)
    producer.start_generation(events_per_second=50)
