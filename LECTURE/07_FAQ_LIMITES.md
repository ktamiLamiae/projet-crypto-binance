# FAQ et limites — comprendre les résultats sans se tromper

---

## 1. Quel modèle utilise-t-on réellement ?

Deux modèles sont valides, mais un seul est réellement utile :

| Modèle | Cible | Résultat | Usage |
|---|---|---|---|
| `risk_gbt_vol15_v1` | volatilité élevée dans 15 min | AUC 0,8611 ; accuracy 77,57 % | **risque, sizing, alertes** |
| `gbt_real_v2` | direction du prix dans 5 min | AUC 0,5237 ; accuracy 51,73 % | baseline de recherche seulement |

Les anciens modèles de direction (`70,92 %`) sont **invalides**.

---

## 2. Pourquoi le modèle de direction a-t-il d'abord donné 70 % ?

À cause d'une **fuite temporelle dans le label**.

Le code comparait la ligne courante à une ligne située 5 minutes **avant** au lieu
de 5 minutes **après** :

```text
label erroné : close(t-5) / close(t) - 1
label correct : close(t+5) / close(t) - 1
```

La feature `return_5m` était donc presque égale au label. Le modèle semblait
très bon, mais il recopiait en réalité une information passée.

Après correction, l'AUC univariée de `return_5m` passe de 0,99998 à 0,5239.

---

## 3. Pourquoi le modèle de direction est-il si faible ?

### 3.1. Les klines ne contiennent pas assez d'information

Les klines OHLCV ne contiennent ni carnet d'ordres, ni liquidité réelle, ni
funding, ni open interest, ni flux des acteurs. Or ces éléments pilotent les
mouvements de prix à court terme.

### 3.2. Le signal est très bruité

Sur 5 minutes, le prix est dominé par le bruit. Les indicateurs techniques
résument le passé, mais ne donnent pas un avantage systématique sur le futur
immédiat.

### 3.3. Les labels se chevauchent

Les labels à 5 minutes se recoupent entre lignes voisines. Les observations ne
sont pas indépendantes et l'évaluation paraît plus précise qu'elle ne l'est.

### 3.4. Le régime change

Les périodes calmes et agitées ne se ressemblent pas. Un modèle appris sur une
période peut se dégrader sur une autre.

### 3.5. Le backtest est négatif

Le modèle de direction perd **56,70 %** sur le test, contre -14,06 % pour un
buy & hold égal-pondéré. Ce n'est pas exploitable.

---

## 4. Pourquoi le modèle de volatilité est-il meilleur ?

La volatilité est **persistante** : un marché agité a tendance à le rester, un
marché calme aussi. C'est le *volatility clustering*.

Les features comme l'ATR, la volatilité 60 minutes et le range contiennent donc
une information réelle sur le risque futur. Le modèle bat la baseline de
persistance :

```text
AUC validation baseline : 0,8506
AUC validation GBT      : 0,8889
AUC test GBT            : 0,8611
```

Le modèle de risque est donc un **vrai modèle utile**, mais il ne prédit pas la
direction du prix.

---

## 5. Que signifie « haute volatilité » ?

Pour chaque minute et chaque symbole, on calcule :

```text
future_vol_15m = écart-type des 15 prochains log-rendements 1 minute
```

Le label vaut 1 si cette volatilité dépasse le **75e percentile du train**.
Autrement dit : les 25 % de fenêtres les plus agitées sont considérées comme
« haute volatilité ».

Le seuil est recalculé sur chaque train de fold ; il n'est jamais choisi sur la
validation ou le test.

---

## 6. Que peut-on faire avec le modèle de risque ?

- réduire la taille des positions ;
- baisser le levier ;
- élargir les stops ;
- déclencher une alerte ;
- filtrer les périodes où le marché est trop instable ;
- adapter le risque d'un portefeuille.

Attention : le score n'est pas un signal d'achat ou de vente. Il indique un
**régime de risque**.

---

## 7. Pourquoi ne pas l'utiliser directement pour trader ?

Parce que :

- il ne dit pas si le prix monte ou descend ;
- les probabilités ne sont pas calibrées ;
- le seuil de volatilité élevée dépend du régime ;
- le modèle n'a pas été testé dans un backtest de stratégie complet ;
- il faut surveiller la dérive et recalibrer les seuils.

Le modèle de risque est un **module de gestion du risque**, pas une stratégie.

---

## 8. Pourquoi l'accuracy du modèle de risque est-elle de 77 % alors que le marché est imprévisible ?

Parce que la question n'est pas la même :

- direction à 5 minutes : très imprévisible ;
- régime de volatilité à 15 minutes : beaucoup plus prévisible.

La volatilité est autocorrélée. Le modèle ne prédit pas le prix ; il prédit
l'amplitude future attendue. C'est pour cela qu'il est bon.

De plus, le test contient 55,15 % de périodes « haute volatilité » ; la baseline
majoritaire est donc de 55,15 %. Le modèle atteint 77,57 %, soit un gain réel de
22,4 points. Le balanced accuracy de 77,83 % confirme que le résultat n'est pas
un artefact du déséquilibre des classes.

---

## 9. Pourquoi ne pas simplement ajouter plus de features ou plus d'arbres pour rendre le modèle de direction bon ?

Ajouter des features aide seulement si elles contiennent une information nouvelle.

Ici, tous les indicateurs ajoutés (RSI, MACD, Bollinger, volumes, cross-asset)
restent dérivés des mêmes prix et volumes agrégés. Ils n'apportent pas le flux
d'ordres ni la liquidité réelle.

Nous avons essayé :

- 180 jours de données ;
- 54 features ;
- GBT simple et GBT profond ;
- validation walk-forward ;
- horizons 15, 30 et 60 minutes.

Résultat : AUC direction autour de 0,52–0,53. Le manque de signal vient des
données, pas du réglage des arbres.

---

## 10. Que faudrait-il pour un vrai bon modèle de direction ?

Par ordre d'utilité :

1. carnet d'ordres réel (imbalance, spread, profondeur) ;
2. funding rate et open interest ;
3. liquidations ;
4. flux des gros acteurs ;
5. données on-chain ou sentiment ;
6. historique plus long et plusieurs régimes ;
7. validation walk-forward sur 6–12 mois.

Sans ces données, une accuracy de 70 %+ sur la direction à 5 minutes est un
signal de fuite de données, pas une réussite.

---

## 11. Peut-on faire confiance aux métriques du modèle de risque ?

Oui, avec les précautions suivantes :

- test de 30 jours, jamais utilisé pour la sélection ;
- 3 folds walk-forward ;
- purge de 15 minutes ;
- AUC test 0,8611 ;
- gain par rapport à la baseline de persistance ;
- matrice de confusion équilibrée (précision 82,5 %, rappel 75,3 %) ;
- balanced accuracy 77,83 %.

Les limites restent :

- un seul test final ;
- pas de validation sur 12 mois ;
- probabilités non calibrées ;
- pas de données de carnet d'ordres ;
- changement possible de régime.

---

## 12. Que dire si quelqu'un demande pourquoi l'ancien score était bon ?

Réponse simple :

> « Il y avait une fuite temporelle dans le label : la cible pointait vers
> `t−5` au lieu de `t+5`. Le modèle utilisait donc une feature qui connaissait
> déjà le résultat. Après correction, les scores sont revenus à un niveau
> réaliste : AUC 0,5237 pour la direction. »

---

## 13. Quels résultats mettre dans le rapport ?

À mettre en avant :

```text
Modèle de risque de volatilité :
AUC test 0,8611 — accuracy 77,57 % — F1 0,7872
```

À mentionner comme limite ou comme travail de recherche :

```text
Modèle de direction :
AUC test 0,5237 — accuracy 51,73 % — non exploitable
```

À ne plus utiliser :

```text
70,92 % d'accuracy sur la direction
```

---

## 14. Peut-on réutiliser le modèle de risque pour améliorer le modèle de direction ?

Oui, c'est une piste raisonnable :

- n'ouvrir des positions que dans certains régimes de volatilité ;
- réduire la taille quand la probabilité de haute volatilité est forte ;
- combiner le score de risque avec un score de direction ;
- tester cette combinaison en walk-forward.

Mais aujourd'hui, le modèle de direction seul reste trop faible pour être
considéré comme une stratégie exploitable.

---

## 15. Conclusion en une phrase

**Le modèle de risque est bon et utile ; le modèle de direction est faible et
les anciens bons scores étaient dus à une fuite de données.**
