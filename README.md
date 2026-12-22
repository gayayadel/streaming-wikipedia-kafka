# Streaming des modifications Wikipédia avec Kafka

[![CI](https://github.com/gayayadel/streaming-wikipedia-kafka/actions/workflows/ci.yml/badge.svg)](https://github.com/gayayadel/streaming-wikipedia-kafka/actions/workflows/ci.yml)

Pipeline de streaming de bout en bout sur un vrai flux public : les **modifications de tous les
wikis Wikimedia** (Wikipédia, Wikidata, Commons…), publiées en continu par
[EventStreams](https://wikitech.wikimedia.org/wiki/Event_Platform/EventStreams), environ
**1 900 événements par minute**.

```
 stream.wikimedia.org          Kafka (Redpanda)                    consommateur              DuckDB
 ┌──────────────┐   SSE   ┌───────────┐  topic wiki.recentchange  ┌──────────────────┐  upsert  ┌──────────────┐
 │ recentchange │ ──────► │ producteur│ ────── 3 partitions ────► │ fenêtres 1 min   │ ───────► │ window_stats │
 └──────────────┘         │ validation│        (clé = wiki)       │ temps d'événement│          │ (fenêtre,wiki)│
                          └─────┬─────┘                           │ watermark, dédup │          └──────────────┘
                                │ invalides                       └────────┬─────────┘
                                ▼                                          │ commit des offsets
                         wiki.recentchange.dlq                             ▼ APRÈS écriture
```

## Ce que le projet montre

| Problème classique du streaming | Solution mise en œuvre |
|---|---|
| Le producteur redémarre | Reprise du flux SSE au dernier `Last-Event-ID` acquitté (checkpoint écrit seulement après `flush`) |
| Retry réseau côté producteur | Producteur idempotent (`enable.idempotence`, `acks=all`) |
| Messages invalides | Contrat de données (`schema.py`) ; les rejets partent dans une **DLQ** au lieu de bloquer le flux |
| Données personnelles | Minimisation : pseudonymes, commentaires et titres de pages utilisateur ne sont jamais publiés dans Kafka |
| Livraison « au moins une fois » | Déduplication par `event_id` (cache borné) |
| Événements en désordre | Fenêtres en **temps d'événement**, watermark avec tolérance de retard ; les retardataires sont comptés à part |
| Ordre garanti seulement par partition | **Watermark par partition** (minimum sur les partitions) : le résultat ne dépend pas de l'ordre de lecture des partitions |
| Crash du consommateur | Offsets validés manuellement, **après** écriture, et jamais au-delà du plus petit offset encore retenu par une fenêtre ouverte ; le puits mémorise la dernière fenêtre publiée |
| Rejeu | Puits **idempotent** (upsert sur `(window_start, wiki)`) : rejouer un topic ne crée ni doublon ni résultat partiel |

Le résultat : chaque fenêtre est publiée **exactement une fois**, même si le consommateur est
tué au milieu du traitement. C'est vérifié par un test qui simule des crashs à différents
moments et compare le résultat à une exécution sans incident (`tests/test_windowing.py`).

## Démarrage

Avec Docker (broker, console web, producteur sur le flux réel et consommateur) :

```bash
docker compose up --build
# console Redpanda : http://localhost:8080 (topics, messages, lag du consommateur)
python -m wikistream.report --db <volume>/wikistream.duckdb
```

Sans Docker, le même traitement peut être rejoué sur l'échantillon enregistré :

```bash
pip install -e ".[dev]"
wikistream simulate --source data/sample/recentchange.jsonl.gz
python -m wikistream.report
pytest -q -m "not kafka"     # tests unitaires
```

Avec un broker démarré (`docker compose up -d redpanda`) :

```bash
wikistream produce --source live                  # flux réel
wikistream produce --source data/sample/recentchange.jsonl.gz --speedup 10   # rejeu accéléré
wikistream process
KAFKA_BOOTSTRAP=localhost:19092 pytest -m kafka   # test d'intégration
```

## Résultats sur un échantillon réel

30 minutes de flux enregistrées le 22/12/2026 (10h05 → 10h36), rejouées dans le pipeline :

![débit](reports/figures/debit.png)

- **57 627 événements** sur **182 wikis**, environ **1 860 par minute** ; 38 % viennent de bots.
- Wikimedia Commons (médias) et Wikidata représentent à eux seuls 57 % de l'activité.
  Certains wikis sont presque entièrement alimentés par des bots (Wiktionnaire malgache,
  Wikipédia en persan ou en ukrainien à ce moment-là).
- **La déduplication a servi pour de vrai** : le serveur a coupé la connexion SSE deux fois
  pendant l'enregistrement ; 4 événements reçus en double, très probablement renvoyés lors
  de ces reprises (`Last-Event-ID`), ont été écartés.
- 4 événements non conformes au contrat ont été rejetés, 0 événement arrivé trop tard
  avec une tolérance de 30 s.
- Les premières et dernières fenêtres sont partielles (début et fin de l'enregistrement).

![top wikis](reports/figures/top_wikis.png)

Le rapport complet (généré automatiquement) est dans [`reports/rapport.md`](reports/rapport.md).

## Tests et CI

- **Tests unitaires** : contrat de données, parseur SSE, fenêtrage (retards, doublons,
  offsets), indépendance vis-à-vis de l'entrelacement des partitions, reprise après crash,
  idempotence du puits.
- **Test d'intégration** (job `integration-kafka` de la CI) : un vrai broker Redpanda est
  démarré dans GitHub Actions ; 20 000 événements réels et 3 messages invalides passent par
  le producteur, Kafka et le consommateur. On vérifie que la DLQ reçoit les rejets et que les
  fenêtres écrites sont **identiques** à celles du rejeu sans broker.
- Lint `ruff` et construction de l'image Docker.

## Structure

```
src/wikistream/
  sse.py         client Server-Sent Events avec reprise (Last-Event-ID)
  schema.py      contrat de données et minimisation
  kafka_io.py    producteur, consommateur, création des topics, CLI
  windowing.py   fenêtres tumbling, watermark par partition, dédup, offsets sûrs
  processor.py   boucle de traitement indépendante de Kafka
  sink.py        puits DuckDB idempotent + état du traitement
  local.py       rejeu sans broker (développement, référence des tests)
  record.py      enregistrement d'un échantillon du flux réel
  report.py      rapport Markdown et figures
data/sample/     30 minutes de flux réel, normalisé et anonymisé
```

## Limites

- L'état des fenêtres ouvertes est en mémoire : le traitement tourne sur **une seule instance**
  du consommateur. Passer à plusieurs instances demanderait un état par partition
  (ce que font Kafka Streams ou Flink).
- Une partition sans aucun trafic bloquerait le watermark ; ici la clé de partition (le wiki)
  répartit le trafic sur toutes les partitions.
- DuckDB n'accepte qu'un écrivain à la fois : en production, le puits serait plutôt
  PostgreSQL, ClickHouse ou un lac de données.

## Données

Flux EventStreams de la Wikimedia Foundation. Contenus sous licence CC BY-SA ; l'échantillon
fourni ne contient ni pseudonyme ni commentaire de modification.

## Licence

MIT
