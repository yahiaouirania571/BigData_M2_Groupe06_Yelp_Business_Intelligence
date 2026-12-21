# Yelp Business Intelligence

## Analyse des établissements et des avis avec PySpark

### 1. Présentation du projet

Ce projet a été réalisé dans le cadre du Master 2 Informatique à
l'Université Akli Mohand Oulhadj de Bouira.

Il consiste à exploiter le **Yelp Open Dataset** afin d'analyser les
établissements, leurs catégories, leurs évaluations et les avis publiés
par les utilisateurs.

L'objectif principal est de mettre en pratique les techniques de
traitement et d'analyse de données volumineuses (*Big Data*) en
utilisant Python et Apache Spark à travers PySpark. Les résultats sont
également exploités avec Spark SQL et représentés graphiquement à l'aide
de Matplotlib.

### 2. Membres du groupe

-   Chalal Emilia
-   Saoudi Manel
-   Tamsaoute Sandra
-   Lounes Amel
-   Yahiaoui Rania

**Encadré par :** W. Boutarene\
**Année universitaire :** 2026--2027

### 3. Jeu de données utilisé

Le projet utilise le **Yelp Open Dataset**, un ensemble de données
contenant des informations sur les établissements et les interactions
des utilisateurs.

Les principaux fichiers exploités sont :

  -----------------------------------------------------------------------
  Fichier                             Description
  ----------------------------------- -----------------------------------
  Business                            Informations sur les établissements
                                      : nom, adresse, ville, catégories,
                                      note moyenne et nombre d'avis.

  Checkin                             Informations relatives aux
                                      check-ins des établissements.

  Review                              Avis des utilisateurs, notes
                                      individuelles, commentaires, dates
                                      et indicateurs d'interaction.
  -----------------------------------------------------------------------

Les fichiers sont au format JSON.

**Source du jeu de données :** https://www.yelp.com/dataset

### 4. Technologies et outils utilisés

-   **Python :** langage de programmation.
-   **Apache Spark :** moteur de traitement de données volumineuses.
-   **PySpark :** API Python permettant d'utiliser Apache Spark.
-   **Spark SQL :** langage SQL pour interroger les données Spark.
-   **JupyterLab :** environnement interactif d'exécution des notebooks.
-   **Pandas :** préparation des résultats destinés à la visualisation.
-   **Matplotlib :** création des graphiques.

### 5. Objectifs et traitements réalisés

#### 5.1. Configuration de l'environnement

-   Vérification de Python et de PySpark.
-   Configuration des variables d'environnement.
-   Création d'une session Spark.
-   Vérification du fonctionnement de Spark.

#### 5.2. Préparation et extraction des données

-   Vérification de l'archive Yelp.
-   Vérification de l'espace disque disponible.
-   Inspection de l'archive.
-   Extraction sélective des fichiers JSON nécessaires.

#### 5.3. Chargement et exploration des données

-   Chargement des fichiers Business, Checkin et Review.
-   Création des DataFrames Spark.
-   Examen des schémas.
-   Affichage des premières lignes.
-   Comptage des enregistrements.

#### 5.4. Statistiques descriptives

-   Calcul des moyennes.
-   Calcul des valeurs minimales et maximales.
-   Calcul des écarts-types.
-   Analyse des notes et du nombre d'avis.

#### 5.5. Qualité et nettoyage des données

-   Détection des valeurs nulles.
-   Détection des doublons.
-   Détection des valeurs anormales.
-   Remplacement des valeurs égales à -1 par NULL dans les colonnes
    useful, funny et cool du DataFrame nettoyé.

#### 5.6. Analyse des établissements

-   Sélection des établissements les mieux notés.
-   Classement selon les notes et le nombre d'avis.
-   Analyse des catégories d'établissements.
-   Comparaison des établissements selon leurs villes.

#### 5.7. Jointure et analyse SQL

-   Jointure entre les DataFrames Business et Review à partir de
    business_id.
-   Création d'une vue temporaire.
-   Exécution de requêtes avec Spark SQL.
-   Calcul du nombre d'établissements et de la note moyenne par ville.

#### 5.8. Analyse temporelle

-   Extraction de l'année à partir de la date des avis.
-   Calcul du nombre d'avis par année.
-   Calcul de la note moyenne par année.
-   Visualisation de l'évolution des avis.

#### 5.9. Fonctions de fenêtre et performances

-   Classement des trois premiers établissements par ville.
-   Utilisation de row_number() et Window.partitionBy().
-   Comparaison des temps d'exécution avec et sans cache.

#### 5.10. Analyses complémentaires

-   Étude de la corrélation entre la note et le nombre d'avis.
-   Comparaison du volume moyen d'avis selon la note.
-   Identification des vingt établissements les plus commentés.
-   Réalisation d'un nuage de points entre le nombre d'avis et la note
    avec une échelle logarithmique.

### 6. Organisation du projet

``` text
Yelp_Business_Intelligence/
│
├── README.md
├── notebooks/
│   ├── 00_environment_test.ipynb
│   └── 01_yelp_business_intelligence.ipynb
├── src/
│   └── (fichiers Python du projet)
├── data/
│   ├── raw/
│   └── processed/
├── results/
│   ├── statistiques/
│   └── graphiques/
├── captures/
│   └── (captures d'écran du projet)
├── requirements.txt
└── rapport_projet.pdf
```

*Remarque : les noms des notebooks et des fichiers doivent être adaptés
aux fichiers réellement déposés dans le dépôt.*

### 7. Installation et exécution

#### Prérequis

-   Python installé.
-   JupyterLab.
-   PySpark.
-   Les bibliothèques nécessaires au projet.
-   Le Yelp Open Dataset.

#### Installation des bibliothèques

Ouvrir un terminal dans le dossier du projet et exécuter :

``` bash
pip install pyspark pandas matplotlib jupyterlab
```

#### Préparation des données

1.  Télécharger le Yelp Open Dataset depuis le site officiel.
2.  Extraire les fichiers nécessaires.
3.  Placer les fichiers JSON dans le dossier `data/raw/`.
4.  Vérifier les chemins des fichiers dans le notebook.

Les fichiers principalement nécessaires sont :

``` text
yelp_academic_dataset_business.json
yelp_academic_dataset_checkin.json
yelp_academic_dataset_review.json
```

#### Lancement du projet

Depuis le terminal, lancer :

``` bash
jupyter lab
```

Ouvrir ensuite le notebook principal et exécuter les cellules dans
l'ordre.

### 8. Résultats obtenus

Les traitements réalisés ont permis notamment de :

-   Charger et explorer 150 346 établissements.
-   Charger 131 930 enregistrements de check-ins.
-   Analyser 6 990 280 avis.
-   Calculer des statistiques descriptives.
-   Identifier et traiter certaines valeurs anormales.
-   Classer les établissements selon leurs notes et leur nombre d'avis.
-   Analyser les catégories et les villes.
-   Étudier l'évolution annuelle des avis.
-   Comparer les performances de Spark avec et sans cache.
-   Réaliser des analyses statistiques et des visualisations
    complémentaires.

Lors du test de performance présenté dans le rapport, le temps mesuré
était de 2,632 secondes sans cache et de 2,483 secondes avec cache.

### 9. Conclusion

Ce projet nous a permis de mettre en pratique les principales
fonctionnalités de PySpark pour le traitement et l'analyse de données
volumineuses.

À travers les différentes étapes, nous avons appris à charger, explorer,
nettoyer, transformer et analyser des données à l'aide d'Apache Spark.

L'utilisation de Spark SQL, des fonctions de fenêtre et des outils de
visualisation nous a également permis d'extraire des informations utiles
du Yelp Open Dataset.

Ce travail nous a ainsi permis de mieux comprendre les étapes d'un
processus complet d'analyse Big Data.

------------------------------------------------------------------------

**Université Akli Mohand Oulhadj de Bouira**\
**Master 2 Informatique --- Année universitaire 2026--2027**
