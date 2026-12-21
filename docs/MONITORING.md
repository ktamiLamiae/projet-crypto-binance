# Monitoring temps réel — Prometheus, Grafana, cAdvisor, Kafka Exporter

**Profils Docker** : `viz`  
**Interfaces** :

- Prometheus : http://localhost:9090
- Grafana : http://localhost:3000 (`admin` / `admin` en local)

---

## 1. Architecture

```text
cAdvisor ─────────────┐
Kafka Exporter ───────┼──► Prometheus ──► Grafana
Prometheus (self) ────┘
```

| Service | Rôle | Port |
|---|---|---|
| `prometheus` | collecte et stockage des métriques | 9090 |
| `grafana` | dashboards et visualisation | 3000 |
| `cadvisor` | métriques CPU/RAM/réseau des conteneurs | 8082 → 8080 |
| `kafka-exporter` | métriques Kafka (brokers, partitions, lag) | 9308 |

---

## 2. Configuration

### 2.1. Prometheus

`prometheus.yml` scrape :

- `prometheus:9090` ;
- `cadvisor:8080` ;
- `kafka-exporter:9308`.

Vérification :

```powershell
Invoke-RestMethod http://localhost:9090/api/v1/targets |
  Select-Object -ExpandProperty data |
  Select-Object -ExpandProperty activeTargets |
  Format-Table job, health, lastError
```

### 2.2. Grafana provisioning

Les fichiers sont montés automatiquement :

```text
dashboards/grafana/provisioning/datasources/prometheus.yml
dashboards/grafana/provisioning/dashboards/dashboards.yml
dashboards/grafana/dashboards/binance_platform.json
```

La datasource `Prometheus` est provisionnée et le dashboard `binance-platform` est chargé dans le dossier `Binance`.

Dashboard :

**http://localhost:3000/d/binance-platform**

---

## 3. Panneaux du dashboard

- nombre de brokers Kafka ;
- nombre de partitions Kafka ;
- lag Kafka par consumer group ;
- CPU des conteneurs ;
- mémoire des conteneurs ;
- débit réseau entrant des conteneurs.

---

## 4. Métriques utiles

```text
kafka_brokers
kafka_topic_partitions
kafka_consumergroup_lag
container_cpu_usage_seconds_total
container_memory_working_set_bytes
container_network_receive_bytes_total
```

Exemple :

```powershell
curl.exe -s http://localhost:9308/metrics | Select-String "kafka_brokers|kafka_topic_partitions"
```

---

## 5. Vérifications effectuées

- Prometheus `/-/healthy` → 200 ;
- Grafana `/login` → 200 ;
- cibles Prometheus : 3/3 `up` ;
- kafka-exporter : `kafka_brokers 1`, `kafka_topic_partitions{topic="binance.trades.raw"} 1` ;
- dashboard Grafana accessible avec `admin/admin` ;
- dashboard provisionné visible dans l'API Grafana.

---

## 6. Limites

- Pas de métriques JMX Spark dans cette itération : le monitoring Spark se limite à cAdvisor et aux journaux.
- Kafka Exporter ne voit pas directement les offsets des requêtes Spark Structured Streaming (pas de consumer group classique) ; le lag affiché concerne les consumer groups Kafka.
- Pas de règles d'alerte Prometheus/Alertmanager configurées.
- Les alertes de volatilité métier ne sont pas encore branchées ; elles passeront par Superset ou un futur job d'alerte.
