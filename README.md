# TP 4 — Architectures pilotées par les événements

## Du cours au TP

Dans une file JMS, les consommateurs se partagent les messages. Sur un topic JMS, chaque abonnement reçoit sa copie. Avec Spring, JmsTemplate publie et @JmsListener déclenche un traitement à la réception. JMS permet aussi une réception synchrone.

Kafka conserve un journal par partition. Les consommateurs interrogent le broker (pull) et suivent leur position (offset). Deux groupes peuvent relire indépendamment le même événement. Au sein d’un groupe, une partition est affectée à un seul consommateur à la fois. L’ordre est garanti dans chaque partition. La réplication sur plusieurs brokers permet de tolérer des pannes. Le TP utilise un seul broker.

Un traitement batch calcule le résultat sur un ensemble fini, par exemple les visites de la veille. Ici Kafka Streams met à jour les statistiques à chaque événement. Spring Cloud Stream relie les fonctions Java aux topics via les binders Kafka et Kafka Streams.

## Démarrage sous Windows

Utiliser PowerShell à la racine du projet. Choisir un seul broker sur le port 9092. Le script reconnaît le JDK 17 installé dans .jdks sur ce PC. Sur un autre poste, définir JAVA_HOME ou mettre java dans le PATH.

### Avec Docker Desktop

```powershell
docker compose up -d
docker compose ps
docker compose exec kafka-broker kafka-console-producer --bootstrap-server localhost:29092 --topic test-tp4
```

Saisir un message et valider par Entrée. Dans un autre terminal, lancer le consommateur.

```powershell
docker compose exec kafka-broker kafka-console-consumer --bootstrap-server localhost:29092 --topic test-tp4 --from-beginning
```

Le port 29092 sert aux clients du conteneur. L’application Windows utilise 127.0.0.1 sur le port 9092. Pour arrêter les services sans supprimer les conteneurs, utiliser `docker compose stop`.

### Sans Docker

Le script télécharge Kafka 3.9.1 si nécessaire, vérifie SHA-512 et extrait l’archive. Il appelle les classes Java des outils console pour éviter les problèmes de longueur des commandes Windows.

```powershell
.\local.ps1 install
.\local.ps1 zk
```

Ouvrir ensuite un terminal par commande, dans cet ordre. Attendre que le broker soit démarré avant de publier.

```powershell
.\local.ps1 broker
.\local.ps1 producer
.\local.ps1 consumer
```

Saisir du texte dans le producteur. Le consommateur lit depuis le début de test-tp4. Arrêter avec Ctrl+C, en terminant par le broker puis ZooKeeper.

## Application

Le JAR compilé est dans target. Pour le reconstruire, exécuter `mvn package` avec Maven et Java 17. Pour le lancer avec un broker actif, exécuter `.\local.ps1 app`. Arrêter avec Ctrl+C. En cas de changement de cluster, utiliser un autre répertoire d’état Kafka Streams dans application.yml avant de recompiler.

Ouvrir [le graphique](http://127.0.0.1:8080/). Le Supplier produit une visite aléatoire par seconde. Les boutons ajoutent des visites via StreamBridge. Exemple de publication manuelle et de lecture SSE dans PowerShell :

```powershell
Invoke-RestMethod -Method Post 'http://127.0.0.1:8080/publish/P1?user=Alice&duration=12'
curl.exe -N http://127.0.0.1:8080/analytics
```

Le topic visits reçoit des PageEvent JSON (page, utilisateur, date UTC, durée en secondes). Le groupe journal affiche chaque visite. Le groupe visites-tp4 filtre P1 et P2, utilise la page comme clé puis compte les visites par fenêtre fixe de dix secondes selon l’horodatage Kafka. La durée ne pondère pas le compteur. Le commit est réglé à 500 ms. InteractiveQueryService interroge le magasin local visites-par-page chaque seconde pour la fenêtre en cours. Cette lecture suppose une seule instance de l’application.

## Ressources

- [Cours de Mohamed Youssfi](https://www.youtube.com/watch?v=6O5dQi3l-hU)
- [Séance pratique](https://www.youtube.com/watch?v=8uY7JE_X_Fw)
- [Apache Kafka 3.9](https://kafka.apache.org/39/getting-started/quickstart/)
- [Guide Docker Confluent](https://developer.confluent.io/quickstart/kafka-docker/)
- [Smoothie Charts 1.36.1](https://cdn.jsdelivr.net/npm/smoothie@1.36.1/smoothie.js)
