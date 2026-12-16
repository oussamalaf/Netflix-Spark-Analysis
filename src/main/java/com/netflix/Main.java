
package com.netflix;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;

public class Main {

    public static void main(String[] args) {

        System.out.println("========================================");
        System.out.println("     NETFLIX BIG DATA ANALYTICS");
        System.out.println("========================================");

        SparkSession spark = SparkConfig.createSparkSession();

        try {

            System.out.println("Version Spark : " + spark.version());

            // MODULE 1 : DATA LOADING

            Dataset<Row> netflixData = DataLoader.loadData(
                    spark,
                    "data/netflix_titles.csv");

            DataLoader.displayData(netflixData);

            // MODULE 2 : DATA CLEANING

            System.out.println("\n===== AVANT NETTOYAGE =====");

            DataCleaner.analyzeMissingValues(netflixData);

            Dataset<Row> cleanedData = DataCleaner.removeDuplicates(netflixData);

            cleanedData = DataCleaner.cleanStrings(cleanedData);

            cleanedData = DataCleaner.handleMissingValues(cleanedData);

            DataCleaner.detectRatingDurationAnomalies(cleanedData);

            cleanedData = DataCleaner.fixRatingDurationAnomalies(cleanedData);

            DataCleaner.detectRatingDurationAnomalies(cleanedData);

            cleanedData = DataCleaner.convertDates(cleanedData);

            cleanedData = DataCleaner.validateReleaseYears(cleanedData);

            cleanedData = DataCleaner.extractDurations(cleanedData);

            cleanedData.cache();

            System.out.println("\n===== APRES NETTOYAGE =====");

            DataCleaner.analyzeMissingValues(cleanedData);

            System.out.println("\n===== SCHEMA FINAL =====");

            cleanedData.printSchema();

            System.out.println("\nNombre de lignes conservees : "
                    + cleanedData.count());

            // EXPORTATION DU DATASET NETTOYE

            ResultExporter.exportCleanedData(cleanedData);

            System.out.println("\nModule Data Cleaning termine !");

            // MODULE 3 : ANALYSE STATISTIQUE

            System.out.println("\n========================================");
            System.out.println("       ANALYSES STATISTIQUES");
            System.out.println("========================================");

            DataAnalyzer.analyzeContentCount(cleanedData);

            DataAnalyzer.analyzeContentPercentage(cleanedData);

            DataAnalyzer.analyzeReleaseYears(cleanedData);

            DataAnalyzer.analyzeTopCountries(cleanedData);

            DataAnalyzer.analyzeTopGenres(cleanedData);

            DataAnalyzer.analyzeRatings(cleanedData);

            DataAnalyzer.analyzeTopDirectors(cleanedData);

            DataAnalyzer.analyzeAverageMovieDuration(cleanedData);

            DataAnalyzer.analyzeTopTVShows(cleanedData);

            DataAnalyzer.analyzeYearlyAdditions(cleanedData);

            System.out.println(
                    "\nLes 10 analyses statistiques sont terminees !");

            // MODULE 4 : SPARK SQL

            System.out.println("\n========================================");
            System.out.println("           ANALYSES SPARK SQL");
            System.out.println("========================================");

            SQLAnalyzer.createViews(cleanedData);

            SQLAnalyzer.queryContentCount(spark);

            SQLAnalyzer.queryReleaseYears(spark);

            SQLAnalyzer.queryRatings(spark);

            SQLAnalyzer.queryTopCountries(spark);

            SQLAnalyzer.queryAverageDuration(spark);

            System.out.println(
                    "\nLes 5 requetes Spark SQL sont terminees !");

            // MODULE 5 : DATAFRAME AVANCE

            System.out.println("\n========================================");
            System.out.println("        ANALYSES AVANCEES");
            System.out.println("========================================");

            // Analyse avancee 1
            AdvancedAnalyzer.analyzeContentGenres(cleanedData);

            // Analyse avancee 2
            AdvancedAnalyzer.analyzeContentCountries(cleanedData);

            // Analyse avancee 3 : Window Functions
            AdvancedAnalyzer.analyzeGenreRanking(cleanedData);

            // Analyse avancee 4 : Evolution mensuelle
            AdvancedAnalyzer.analyzeMonthlyAdditions(cleanedData);

            System.out.println(
                    "\nLes 4 analyses avancees sont terminees !");

            System.out.println(
                    "\nModule DataFrame avance termine !");

            // MODULE 6 : EXPORTATION DES STATISTIQUES

            System.out.println("\n========================================");
            System.out.println("       EXPORTATION DES RESULTATS");
            System.out.println("========================================");

            ResultExporter.exportStatistics(cleanedData);

            System.out.println(
                    "\nModule Exportation termine !");

            cleanedData.unpersist();

        } finally {

            spark.stop();
            System.out.println("Spark arrete correctement.");

        }
    }
}
