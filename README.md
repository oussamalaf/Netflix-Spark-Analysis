
# Netflix Big Data Analytics

![Java](https://img.shields.io/badge/Java-17-orange)
![Apache Spark](https://img.shields.io/badge/Apache%20Spark-3.5.8-red)
![Python](https://img.shields.io/badge/Python-3.12-blue)
![Maven](https://img.shields.io/badge/Maven-Build-green)

## Présentation du projet

Netflix Big Data Analytics est un projet académique
d'analyse de données utilisant Apache Spark et Java.

Son objectif est d'explorer un dataset historique du
catalogue Netflix, de nettoyer les données, de réaliser
des analyses statistiques et de produire des visualisations.

## Objectifs

- Charger et explorer un dataset CSV.
- Nettoyer et transformer les données.
- Détecter les valeurs manquantes et les anomalies.
- Réaliser des analyses avec l'API DataFrame.
- Exécuter des requêtes Spark SQL.
- Utiliser les jointures et les Window Functions.
- Exporter les résultats au format CSV.
- Générer des visualisations statistiques avec Python.

## Technologies utilisées

| Technologie | Rôle |
|---|---|
| Java 17 | Développement principal |
| Apache Spark 3.5.8 | Traitement des données |
| Spark SQL | Requêtes analytiques |
| Scala 2.12 | Compatibilité des dépendances Spark |
| Maven | Gestion des dépendances |
| Python 3.12 | Visualisation |
| Pandas | Lecture des résultats CSV |
| Matplotlib | Génération des graphiques |
| Git et GitHub | Gestion des versions |
| VS Code | Environnement de développement |

## Architecture

```mermaid
flowchart TD
    A[Dataset Netflix CSV] --> B[DataLoader]
    B --> C[DataCleaner]
    C --> D[DataAnalyzer]
    C --> E[SQLAnalyzer]
    C --> F[AdvancedAnalyzer]
    D --> G[ResultExporter]
    E --> G
    F --> G
    G --> H[Resultats CSV]
    H --> I[Python et Matplotlib]
    I --> J[8 graphiques PNG]
```

## Structure du projet

```text
Netflix-Spark-Analysis/
├── .mvn/
│   └── jvm.config
├── data/
│   └── netflix_titles.csv
├── output/
│   ├── charts/
│   ├── cleaned_data/
│   ├── statistics/
│   └── reports/
├── scripts/
│   └── generate_charts.py
├── src/
│   └── main/
│       └── java/com/netflix/
│           ├── Main.java
│           ├── SparkConfig.java
│           ├── DataLoader.java
│           ├── DataCleaner.java
│           ├── DataAnalyzer.java
│           ├── SQLAnalyzer.java
│           ├── AdvancedAnalyzer.java
│           └── ResultExporter.java
├── .gitignore
├── pom.xml
├── requirements.txt
└── README.md
```

Les dossiers de données et de résultats intermédiaires
sont générés ou préparés localement.

## Modules fonctionnels

### Module 1 - Data Loading

- Chargement du fichier CSV.
- Exploration du dataset.
- Affichage du schéma.
- Comptage des enregistrements.

### Module 2 - Data Cleaning

- Détection des valeurs manquantes.
- Détection des doublons.
- Nettoyage des chaînes de caractères.
- Correction des anomalies de classification et de durée.
- Conversion des dates.
- Extraction des durées et du nombre de saisons.
- Validation du dataset exporté.

### Module 3 - Analyse statistique

1. Nombre de films et de séries.
2. Proportions des films et des séries.
3. Top 10 des années de sortie.
4. Top 10 des pays de production.
5. Top 10 des genres.
6. Classifications d'âge.
7. Top 10 des réalisateurs.
8. Statistiques des durées des films.
9. Séries possédant le plus de saisons.
10. Évolution annuelle des ajouts.

### Module 4 - Spark SQL

- Création de vues temporaires.
- Comptage des films et des séries.
- Classement des années de sortie.
- Analyse des classifications.
- Classement des pays.
- Statistiques des durées.

### Module 5 - DataFrame avancé

- Jointure entre contenus et genres.
- Jointure entre contenus et pays.
- Agrégations avancées.
- Window Functions et classement par type.
- Analyse mensuelle et cumul des ajouts.

### Module 6 - Exportation et visualisation

- Exportation du dataset nettoyé.
- Exportation de huit statistiques CSV.
- Génération de huit graphiques PNG.
- Validation numérique des résultats.

## Résultats principaux

| Indicateur | Résultat |
|---|---:|
| Nombre total de contenus | 8 807 |
| Nombre de films | 6 131 |
| Nombre de séries | 2 676 |
| Proportion de films | 69,62 % |
| Proportion de séries | 30,38 % |
| Durée moyenne des films | 99,56 min |
| Nombre moyen de saisons | 1,76 |
| Relations contenu-genre | 19 323 |
| Relations contenu-pays | 10 012 |
| Contenus avec date connue | 8 797 |
| Analyses statistiques | 10 |
| Requêtes Spark SQL | 5 |
| Analyses avancées | 4 |
| Graphiques générés | 8 |

## Visualisations

### 1. Répartition des films et séries

![Films et series](output/charts/01_content_types.png)

### 2. Top 10 des pays de production

![Pays](output/charts/02_top_countries.png)

### 3. Évolution des années de sortie

![Annees](output/charts/03_release_years.png)

### 4. Top 10 des genres

![Genres](output/charts/04_top_genres.png)

### 5. Classifications d'âge

![Ratings](output/charts/05_ratings.png)

### 6. Distribution des durées des films

![Durees](output/charts/06_movie_durations.png)

### 7. Évolution annuelle des ajouts

![Ajouts annuels](output/charts/07_yearly_additions.png)

### 8. Évolution mensuelle des ajouts

![Ajouts mensuels](output/charts/08_monthly_additions.png)

## Installation et exécution

### Prérequis

- Java JDK 17
- Apache Maven
- Python 3.12
- Git

Les dépendances Apache Spark sont téléchargées
automatiquement par Maven.

### Préparation du dataset

Depuis la racine du projet :

```bash
mkdir -p data

curl -fL "https://zenodo.org/records/13925131/files/netflix_titles.csv?download=1" \
-o data/netflix_titles.csv
```

### Solution alternative de récupération du dataset

En cas d'erreur HTTP 403 lors du téléchargement
depuis Zenodo, accéder directement à la page suivante :

https://zenodo.org/records/13925131

Télécharger manuellement le fichier netflix_titles.csv
si le site autorise le téléchargement, puis le placer
dans le dossier data/ à la racine du projet.

Il est également possible d'utiliser une copie locale
du dataset original obtenue légalement.

### Tests de reproductibilité

Le projet a été cloné depuis GitHub dans un nouveau
répertoire de test.

Les vérifications suivantes ont été réalisées :

- Installation des dépendances dans un nouvel environnement Python.
- Compilation et exécution complète d'Apache Spark.
- Régénération des huit fichiers statistiques CSV.
- Comparaison des huit statistiques avec les résultats originaux.
- Régénération et validation des huit images PNG.

Résultats :

- 8/8 statistiques identiques.
- 8/8 images PNG valides.
- Aucune différence statistique détectée.
- BUILD SUCCESS.

Les tests ont été réalisés sur macOS avec Java 17
et Python 3.12, en utilisant une copie locale du dataset
à la suite d'une erreur HTTP 403 sur Zenodo.

### Configuration Java sur macOS

```bash
export JAVA_HOME=$(/usr/libexec/java_home -v 17)
export PATH="$JAVA_HOME/bin:$PATH"
```

### Exécution de l'application Spark

```bash
mvn clean compile exec:exec \
-Dexec.executable="$JAVA_HOME/bin/java" \
-Dexec.args="@.mvn/jvm.config -classpath %classpath com.netflix.Main"
```

### Configuration de Python

```bash
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
```

### Génération des graphiques

```bash
.venv/bin/python scripts/generate_charts.py
```

Les graphiques sont enregistrés dans :

```text
output/charts/
```

## Validation

Les vérifications numériques réalisées confirment :

- Conservation des 8 807 contenus.
- Absence de différences après réimportation du CSV nettoyé.
- Cohérence des résultats Spark SQL et DataFrame vérifiés.
- Conservation des 6 131 films dans l'analyse des durées.
- Égalité des totaux annuels et mensuels : 8 797.
- Génération des huit fichiers PNG.

## Source des données

Dataset Netflix Titles, récupéré depuis Zenodo :

https://zenodo.org/records/13925131

Ce dataset représente un catalogue historique et non
le catalogue Netflix actuel.

Les données manquantes sont prises en compte dans
l'interprétation des résultats.

Le projet est réalisé à des fins académiques et
n'est pas affilié à Netflix.

## Limites et perspectives

- Dataset historique de taille limitée.
- Certaines informations sont manquantes.
- Exécution de Spark en mode local.
- Absence de données concernant les audiences.
- Possibilité d'intégrer un cluster Spark distribué.
- Possibilité de développer un tableau de bord interactif.
- Possibilité d'ajouter des analyses prédictives.

## Dashboard web interactif

Le projet intègre une interface web développée avec
Streamlit et Plotly, exploitant les données nettoyées
par Apache Spark.

### Fonctionnalités

- Indicateurs dynamiques du catalogue.
- 8 graphiques interactifs.
- Filtres par type, pays, genre et année de sortie.
- Recherche de films et de séries par titre.
- Export du catalogue filtré au format CSV.
- Interface sombre adaptée à la visualisation des données.

### Lancement du dashboard

Depuis la racine du projet, après avoir exécuté
le traitement Apache Spark et généré les données nettoyées :

```bash
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
python -m streamlit run dashboard/app.py
```

Accéder ensuite à :

http://localhost:8501

### Technologies

- Apache Spark : traitement des données.
- Java et Maven : pipeline d'analyse.
- Pandas : filtrage et agrégation des données préparées.
- Streamlit : interface web.
- Plotly : visualisations interactives.

Les résultats reposent sur un jeu de données historique
et ne représentent pas le catalogue Netflix en temps réel.

## Auteurs — Équipe du projet

Ce projet a été réalisé dans le cadre du module Big Data
et Apache Spark.

### Membres de l'équipe

- Oussama Lafouyri
- Nada El Ayadi
- Zakaria Ouahdani
- Ziad Ouizid

### Année universitaire

2026-2027
