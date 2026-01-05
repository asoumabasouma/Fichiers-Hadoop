from kafka import KafkaConsumer
import json
from collections import Counter, defaultdict
from datetime import datetime
import os
import subprocess

class EcommerceConsumer:
    def __init__(self):
        print("🔌 Connexion à Kafka...")
        try:
            self.consumer = KafkaConsumer(
                'events',
                bootstrap_servers=['localhost:9092'],
                value_deserializer=lambda m: json.loads(m.decode('utf-8')),
                auto_offset_reset='earliest',  # Lire depuis le début
                enable_auto_commit=True,
                group_id='analytics-group'
            )
            print("✅ Connecté à Kafka (localhost:9092)")
        except Exception as e:
            print(f"❌ Erreur connexion Kafka: {e}")
            raise
        
        self.stats = Counter()
        self.product_views = Counter()
        self.user_activity = defaultdict(int)
        self.revenue = 0
        self.buffer = []
        self.buffer_size = 1000
        
    
    def process_realtime(self):
        """Traitement temps réel des événements"""
        print("\n🔄 TRAITEMENT TEMPS RÉEL DÉMARRÉ")
        print("=" * 60)
        
        for message in self.consumer:
            event = message.value
            
            # Traiter événement
            self.process_event(event)
            
            # Buffer pour HDFS ou sauvegarde locale
            self.buffer.append(event)
            
            # Afficher stats toutes les 100 événements
            total = sum(self.stats.values())
            if total % 100 == 0:
                self.display_stats()
            
            # Écrire dans HDFS/local par batch
            if len(self.buffer) >= self.buffer_size:
                self.write_to_hdfs()
    
    def process_event(self, event):
        """Traiter un événement"""
        event_type = event['event_type']
        
        # Stats globales
        self.stats[event_type] += 1
        
        # Stats par produit
        if 'product_id' in event:
            if event_type == 'view':
                self.product_views[event['product_id']] += 1
        
        # Activité utilisateur
        self.user_activity[event['user_id']] += 1
        
        # Revenus
        if event_type == 'purchase' and 'price' in event:
            self.revenue += event['price']
    
    def display_stats(self):
        """Afficher statistiques temps réel"""
        total = sum(self.stats.values())
        
        print(f"\n{'='*60}")
        print(f"📊 STATISTIQUES TEMPS RÉEL ({datetime.now().strftime('%H:%M:%S')})")
        print(f"{'='*60}")
        print(f"📈 Total événements : {total:,}")
        print(f"\n🔹 Par type d'événement :")
        for event_type, count in self.stats.most_common():
            pct = (count/total)*100
            bar = '█' * int(pct/2)
            print(f"  {event_type:12} : {count:6,} ({pct:5.1f}%) {bar}")
        
        print(f"\n🏆 Top 5 produits vus :")
        for product_id, views in self.product_views.most_common(5):
            print(f"  {product_id:15} : {views:4,} vues")
        
        print(f"\n👥 Utilisateurs actifs : {len(self.user_activity):,}")
        print(f"💰 Revenus total : ${self.revenue:,.2f}")
        print(f"{'='*60}\n")
    
    def write_to_hdfs(self):
        """Écrire batch dans HDFS ou sauvegarde locale"""
        if not self.buffer:
            return
        
        try:
            # Créer fichier local temporaire
            timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
            filename = f"events_{timestamp}.json"
            
            # Écrire localement
            with open(filename, 'w') as f:
                for event in self.buffer:
                    f.write(json.dumps(event) + '\n')
            
            print(f"💾 {len(self.buffer)} événements sauvegardés localement ({filename})")
            
            # Nettoyer buffer
            self.buffer = []
            
        except Exception as e:
            print(f"⚠️  Erreur écriture: {e}")
            # Ne pas perdre les données, garder dans buffer
    
    def save_analytics_local(self):
        """Sauvegarder analytics localement"""
        with open('analytics_report.txt', 'w', encoding='utf-8') as f:
            total = sum(self.stats.values())
            f.write("="*60 + "\n")
            f.write("RAPPORT D'ANALYSE E-COMMERCE\n")
            f.write("="*60 + "\n\n")
            f.write(f"Total événements : {total:,}\n\n")
            
            f.write("Par type d'événement :\n")
            for event_type, count in self.stats.most_common():
                pct = (count/total)*100
                f.write(f"  {event_type:12} : {count:6,} ({pct:5.1f}%)\n")
            
            f.write(f"\nTop 10 produits vus :\n")
            for product_id, views in self.product_views.most_common(10):
                f.write(f"  {product_id:15} : {views:4,} vues\n")
            
            f.write(f"\nUtilisateurs actifs : {len(self.user_activity):,}\n")
            f.write(f"Revenus total : ${self.revenue:,.2f}\n")
        
        print("📄 Rapport sauvegardé : analytics_report.txt")


if __name__ == "__main__":
    consumer = EcommerceConsumer()
    
    try:
        consumer.process_realtime()
    except KeyboardInterrupt:
        print("\n\n⏹️  Arrêt...")
        consumer.display_stats()
        consumer.save_analytics_local() 