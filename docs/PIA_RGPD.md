# Analyse d’impact relative à la protection des données (PIA / AIPD)

**Projet** : plateforme Big Data Lakehouse d’analyse des marchés de cryptomonnaies Binance  
**Traitement** : collecte, agrégation et prédiction sur des données publiques de marché  
**Date** : 21 décembre 2026  
**Responsable de traitement (simulé)** : trinôme de projet académique  
**Statut** : analyse documentaire — aucune données personnelle réelle traitée

---

## 1. Contexte

Le projet collecte des données de marché publiques Binance :

- transactions (`@trade`) ;
- chandeliers (`@kline_1m`) ;
- carnet d’ordres (`@depth20@100ms`).

Ces données sont utilisées pour :

- construire un Lakehouse Bronze/Silver/Gold ;
- calculer des indicateurs de marché ;
- entraîner un modèle de prédiction de direction à court terme ;
- produire des tableaux de bord et des alertes.

---

## 2. Données traitées

| Catégorie | Exemples | Nature |
|---|---|---|
| Données de marché | symbole, prix, quantité, volume, horodatage | publiques |
| Identifiant technique | `trade_id` Binance | pseudonyme technique de transaction |
| Carnet d’ordres | meilleur bid/ask, volumes | publiques |
| Données dérivées | VWAP, volatilité, RSI, prédictions | agrégées / calculées |
| Métadonnées | offsets Kafka, timestamps d’ingestion, lineage | techniques |

### 2.1. Absence de PII

Le projet ne traite pas :

- de nom, prénom, adresse, email, téléphone ;
- de compte utilisateur ou portefeuille ;
- d’identifiant client ;
- de données de localisation ;
- de données de paiement.

Le `trade_id` identifie une transaction sur la blockchain/marché, pas une personne physique. Il n’est pas rattaché à un client chez Binance dans les données publiques.

**Conclusion** : aucune donnée personnelle au sens du RGPD n’est traitée dans le périmètre actuel.

---

## 3. Finalités et base légale

| Finalité | Base légale envisagée |
|---|---|
| Analyse de marché | intérêt légitime / recherche scientifique |
| Démonstration pédagogique | base académique, absence de données personnelles |
| Prédiction directionnelle | recherche et développement |
| Monitoring technique | intérêt légitime de sécurité et d’exploitation |

En l’absence de PII, les droits des personnes concernées ne s’appliquent pas directement. Une base légale reste documentée pour la traçabilité.

---

## 4. Nécessité et proportionnalité

- **Minimisation** : seuls les champs de marché strictement nécessaires sont conservés.
- **Durée** : Kafka 7 jours, Bronze 30 jours, Silver 90 jours, Gold 365 jours, historique gouvernance 730 jours.
- **Agrégation** : les tables Gold et les prédictions sont agrégées par paire et par fenêtre.
- **Pas de profilage individuel** : aucune décision automatisée concernant une personne.

---

## 5. Destinataires et transferts

Destinataires techniques :

- conteneurs locaux du projet ;
- Airflow, Spark, MinIO, MLflow, Superset, Grafana.

Aucun transfert hors de la machine locale dans le cadre du projet.  
En production, il faudrait documenter :

- hébergement ;
- localisation des données ;
- sous-traitants ;
- éventuels transferts hors UE.

---

## 6. Mesures de sécurité

- RBAC MinIO par rôle (`ingestion`, `etl`, `mlops`, `analyst`, `auditor`) ;
- secrets dans `.env` non versionné ;
- réseau Docker dédié ;
- pas d’accès public aux services ;
- contrôles qualité avant publication Silver ;
- lignage et catalogue de métadonnées ;
- rétention et purge (`VACUUM`) ;
- audit des runs ML (AUC, F1, backtest, version).

---

## 7. Risques

| Risque | Probabilité | Impact | Mesure |
|---|---|---|---|
| Fuite d’un secret MinIO | faible | élevé | rotation, coffre-fort, moindre privilège |
| Accès non autorisé aux tables Gold | faible | moyen | RBAC, analyst en lecture seule |
| Ré-identification | très faible | faible | pas de PII, agrégation |
| Conservation excessive | moyenne | faible | rétention + VACUUM |
| Empoisonnement des données | faible | moyen | contrôles qualité, quarantaine |
| Biais du modèle | moyenne | moyen | backtest, validation continue, documentation |
| Utilisation abusive des prédictions | faible | moyen | pas de décision automatisée, disclaimer |

---

## 8. Droits des personnes

En l’absence de données personnelles, les droits d’accès, rectification, effacement, portabilité et opposition ne s’appliquent pas directement.

Si le projet ajoute plus tard des traders fictifs ou des identifiants utilisateurs :

1. documenter la base légale ;
2. hacher les identifiants (`SHA-256` + sel) ;
3. restreindre l’accès aux tables concernées ;
4. prévoir un processus d’effacement :
   - suppression des lignes dans Bronze/Silver/Gold/ML ;
   - `VACUUM` des tables Delta ;
   - purge des logs et sauvegardes ;
   - preuve d’effacement ;
5. mettre à jour la PIA.

---

## 9. Conclusion

Le traitement porte sur des **données publiques de marché** et ne contient pas de données à caractère personnel. Le risque RGPD est donc faible.

Une **surveillance** reste nécessaire :

- ne pas introduire de PII dans les données de test ;
- maintenir la politique de rétention ;
- documenter toute enrichissement futur ;
- réaliser une nouvelle PIA si le périmètre change.

**Décision** : aucun DPIA complet n’est requis pour le périmètre actuel, mais cette PIA est conservée comme preuve de conformité et de minimisation.
