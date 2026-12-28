# Glossaire — mots du projet expliqués simplement

---

## Données et marché

**Kline (bougie)**  
Résumé des échanges d'un actif sur une période fixe (ici 1 minute) :
ouverture, plus haut, plus bas, clôture, volume, nombre de trades. Aussi appelée
*candlestick*.

**OHLC**  
Open, High, Low, Close : les quatre prix clés d'une bougie.

**Volume**  
Quantité d'actif échangée pendant une période.

**Volume quote**  
Volume exprimé en USDT. Permet de comparer la valeur échangée.

**VWAP**  
Prix moyen pondéré par le volume : moyenne des prix, pondérée par les quantités
échangées.

**Carnet d'ordres (order book / depth)**  
Liste des ordres d'achat et de vente en attente. Il donne la liquidité disponible
et le spread.

**Spread**  
Écart entre le meilleur prix d'achat et le meilleur prix de vente.

**Order book imbalance**  
Déséquilibre entre la pression acheteuse et vendeuse du carnet d'ordres.

**Taker buy volume**  
Volume des acheteurs qui prennent la liquidité disponible (ordres au marché).
C'est le volume acheteur agressif fourni par Binance dans les klines.

**Buy/sell ratio**  
Rapport entre volume acheteur agressif et volume vendeur agressif.

**Volatilité**  
Ampleur des variations de prix. Une volatilité élevée signifie que le prix bouge
fort et vite ; une volatilité faible signifie qu'il reste relativement stable.

**Volatility clustering**  
Tendance de la volatilité à se regrouper : une période agitée a plus de chances
d'être suivie d'une période agitée. C'est ce phénomène qui rend la volatilité
prévisible.

**Estimateur de Parkinson**  
Méthode de calcul de volatilité à partir du plus haut et du plus bas d'une
bougie : `sqrt(ln(high/low)² / (4 ln 2))`.

---

## Données du projet

**Mock**  
Données simulées, utilisées pour tester le pipeline sans dépendre de Binance.
Les scores mock historiques sont invalides à cause du bug de label.

**NiFi**  
Outil d'ingestion temps réel. Dans le projet, il lit le WebSocket Binance et
publie les trades dans Kafka.

**Kafka**  
File de messages temps réel. Le topic principal est `binance.trades.raw`.

**Bronze**  
Couche Delta contenant les messages bruts, avec métadonnées d'ingestion.

**Silver**  
Couche Delta nettoyée et typée, avec les trades structurés.

**Gold**  
Couche Delta analytique : bougies et métriques prêtes pour la BI et le ML.

**Delta Lake**  
Format de table de données transactionnel utilisé par Spark pour Bronze, Silver
et Gold.

**Spark**  
Moteur de traitement distribué utilisé pour transformer les données et entraîner
les modèles.

**MinIO**  
Stockage objet compatible S3, utilisé localement comme data lake.

**MLflow**  
Outil de suivi des expériences ML : paramètres, métriques, modèles et Model
Registry.

---

## Machine Learning

**Feature**  
Variable d'entrée du modèle. Exemples : rendement 1 minute, RSI, volatilité,
volume, ratio acheteur/vendeur.

**Label / cible**  
La réponse que le modèle doit apprendre. Ici :
`label_up_next = 1 si close(t+5) > close(t)`, pour la direction ;
`label_high_vol = 1 si la volatilité future 15 min est élevée`, pour le risque.

**Horizon**  
Durée future utilisée pour construire le label : 5 minutes pour la direction,
15 minutes pour la volatilité.

**Fuite temporelle (data leakage)**  
Situation où une information du futur (ou une information déjà connue) entre
dans les features ou le label d'une manière qui donne un faux sentiment de
performance. C'était le bug du premier modèle.

**Train / validation / test**  
Trois ensembles de données. Le train sert à apprendre, la validation à comparer
les configurations, le test à mesurer une seule fois la performance finale.

**Split chronologique**  
Découpage où le passé sert à entraîner et le futur à tester. On ne mélange pas
les dates.

**Walk-forward**  
Validation qui répète l'entraînement sur plusieurs fenêtres successives pour
tester le modèle sur plusieurs périodes.

**Purge**  
Suppression de quelques minutes à la frontière entre train et validation/test
pour éviter que les labels (qui regardent le futur) ne fuient d'un ensemble à
l'autre.

**Baseline**  
Modèle ou règle de référence simple. Exemple : prédire toujours la classe
majoritaire ; ici accuracy 51,56 % pour la direction et 55,15 % pour la
volatilité.

**Overfitting (surapprentissage)**  
Quand le modèle apprend trop les spécificités des données d'entraînement et ne
généralise pas sur le test ou en production.

**Accuracy**  
Pourcentage de prédictions correctes :
`(TP + TN) / total`. Peut être trompeuse si les classes sont déséquilibrées.

**Précision**  
Parmi les prédictions positives, proportion qui sont réellement positives :
`TP / (TP + FP)`.

**Rappel (recall)**  
Parmi les vrais positifs, proportion que le modèle a détectés :
`TP / (TP + FN)`.

**F1**  
Moyenne harmonique de la précision et du rappel.

**Matrice de confusion**  
Tableau qui compte les vrais positifs (TP), faux positifs (FP), vrais négatifs
(TN) et faux négatifs (FN).

**Balanced accuracy**  
Moyenne du rappel de la classe positive et du rappel de la classe négative.
Utile quand les classes sont déséquilibrées.

**ROC AUC**  
Mesure la capacité du modèle à classer les positifs au-dessus des négatifs, de
0,5 (hasard) à 1 (parfait). Plus robuste que l'accuracy pour comparer des
modèles.

**Seuil (threshold)**  
Valeur de probabilité à partir de laquelle on prédit la classe positive. Pour
le modèle de risque, on peut choisir un seuil selon que l'on préfère détecter
plus de volatilité (rappel) ou moins de fausses alertes (précision).

**Modèle GBT (Gradient Boosted Trees)**  
Ensemble d'arbres de décision, entraînés successivement pour corriger les erreurs.
Utilisé pour le modèle de risque et de direction.

**Random Forest**  
Ensemble d'arbres de décision indépendants. Utilisé comme challenger.

**Backtest**  
Simulation d'une stratégie sur des données passées. Attention : un backtest n'est
pas une preuve de performance future.

**Drawdown**  
Baisse maximale d'un portefeuille depuis son plus haut. Mesure le risque de
perte.

**Sharpe**  
Ratio rendement/risque. Plus il est élevé, meilleur est le rendement ajusté au
risque.

**Model Registry**  
Catalogue MLflow des modèles entraînés et de leurs versions.

**Run MLflow**  
Une exécution d'entraînement, avec ses paramètres, métriques et artefacts.

---

## Gouvernance et exploitation

**Catalogue de données**  
Liste des tables avec leur propriétaire, leur couche, leur sensibilité, leur
rétention et leurs règles qualité.

**Lignage (lineage)**  
Ensemble des liens amont/aval entre tables : d'où vient une donnée, où elle va.

**RBAC**  
Contrôle d'accès par rôle. Exemple : `analyst` peut lire Gold mais pas Bronze.

**PIA RGPD**  
Analyse de conformité relative à la protection des données personnelles.

**Rétention**  
Durée pendant laquelle une donnée est conservée. Le projet utilise Delta VACUUM
et une politique de rétention.

**VACUUM**  
Commande Delta qui supprime les anciens fichiers non référencés par la table.

**Spark Thrift Server**  
Serveur SQL qui expose les tables Delta à des outils comme Superset.

**Superset**  
Outil de BI et de dashboards.

**Prometheus / Grafana**  
Prometheus collecte les métriques ; Grafana les affiche.

**cAdvisor**  
Collecte CPU, mémoire et réseau des conteneurs.

**Kafka Exporter**  
Expose des métriques Kafka (brokers, partitions, lag).

---

## Les trois phrases à retenir

1. **Le modèle de direction n'est pas bon** : AUC 0,5237, accuracy 51,73 %, proche du hasard.
2. **Le modèle de risque de volatilité est bon** : AUC 0,8611, accuracy 77,57 %, utile pour le risque.
3. **Les anciens 70 % étaient un bug de label** : le label regardait `t-5` au lieu de `t+5`.
