
package com.netflix;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;

public class ResultExporter {

    // Exportation du dataset nettoye
    public static void exportCleanedData(Dataset<Row> data) {

        System.out.println(
                "\n===== EXPORTATION DU DATASET ====="
        );

        String outputPath =
                "output/cleaned_data/netflix_cleaned";

        data.coalesce(1)
                .write()
                .mode("overwrite")
                .option("header", "true")
                .option("encoding", "UTF-8")
                .option("quoteAll", "true")
                .option("escape", "\"")
                .option("dateFormat", "yyyy-MM-dd")
                .csv(outputPath);

        System.out.println("Exportation CSV terminee !");
        System.out.println("Destination : " + outputPath);

        Dataset<Row> exportedData = data.sparkSession()
                .read()
                .schema(data.schema())
                .option("header", "true")
                .option("multiLine", "true")
                .option("escape", "\"")
                .option("dateFormat", "yyyy-MM-dd")
                .option("mode", "FAILFAST")
                .csv(outputPath);

        long originalCount = data.count();
        long exportedCount = exportedData.count();

        System.out.println(
                "Lignes exportees : " + exportedCount
        );

        System.out.println(
                "Colonnes exportees : "
                + exportedData.columns().length
        );

        if (originalCount != exportedCount) {

            throw new IllegalStateException(
                    "Nombre de lignes exportees incorrect !"
            );
        }

        long differences =
                data.exceptAll(exportedData).count()
                + exportedData.exceptAll(data).count();

        System.out.println(
                "Differences detectees : " + differences
        );

        if (differences != 0) {

            throw new IllegalStateException(
                    "Les donnees exportees sont differentes !"
            );
        }

        System.out.println("Validation du CSV reussie !");
    }

    // Methode generique d'exportation des statistiques
    private static void exportCSV(
            Dataset<Row> result,
            String fileName) {

        String outputPath =
                "output/statistics/" + fileName;

        result.coalesce(1)
                .write()
                .mode("overwrite")
                .option("header", "true")
                .option("encoding", "UTF-8")
                .option("quoteAll", "true")
                .option("escape", "\"")
                .csv(outputPath);

        System.out.println(
                "Export reussi : " + outputPath
        );

        System.out.println(
                "Nombre de lignes : " + result.count()
        );
    }

    // Exportation des statistiques
    public static void exportStatistics(Dataset<Row> data) {

        System.out.println(
                "\n===== EXPORTATION DES STATISTIQUES ====="
        );

        SparkSession spark = data.sparkSession();

        // Statistique 1 : Films et series
        Dataset<Row> contentTypes = spark.sql("""
                SELECT type, COUNT(*) AS total
                FROM netflix
                GROUP BY type
                ORDER BY total DESC
                """);

        exportCSV(contentTypes, "content_types");

        // Statistique 2 : Top 10 des pays
        Dataset<Row> topCountries = spark.sql("""
                SELECT country, COUNT(*) AS total
                FROM netflix_countries
                GROUP BY country
                ORDER BY total DESC, country ASC
                LIMIT 10
                """);

        exportCSV(topCountries, "top_countries");

        // Statistique 3 : Evolution des annees de sortie
        Dataset<Row> releaseYears = spark.sql("""
                SELECT release_year, COUNT(*) AS total
                FROM netflix
                WHERE release_year IS NOT NULL
                GROUP BY release_year
                ORDER BY release_year ASC
                """);

        exportCSV(releaseYears, "release_years");

        // Statistique 4 : Top 10 des genres
        Dataset<Row> topGenres = spark.sql("""
                SELECT genre, COUNT(*) AS total
                FROM (
                    SELECT DISTINCT
                        show_id,
                        TRIM(genre_name) AS genre
                    FROM netflix
                    LATERAL VIEW EXPLODE(
                        SPLIT(listed_in, ',')
                    ) genres AS genre_name
                    WHERE TRIM(genre_name) <> ''
                      AND TRIM(genre_name) <> 'Unknown'
                ) AS content_genres
                GROUP BY genre
                ORDER BY total DESC, genre ASC
                LIMIT 10
                """);

        exportCSV(topGenres, "top_genres");

        
        // Statistique 5 : Classifications d'age
        Dataset<Row> ratings = spark.sql("""
                SELECT rating, COUNT(*) AS total
                FROM netflix
                WHERE rating IS NOT NULL
                  AND rating <> 'Unknown'
                GROUP BY rating
                ORDER BY total DESC, rating ASC
                """);

        exportCSV(ratings, "ratings");

        // Statistique 6 : Distribution des durees
        Dataset<Row> movieDurations = spark.sql("""
                SELECT duration_minutes,
                       COUNT(*) AS total
                FROM netflix_movies
                GROUP BY duration_minutes
                ORDER BY duration_minutes ASC
                """);

        exportCSV(movieDurations, "movie_durations");

        // Statistique 7 : Evolution annuelle des ajouts
        Dataset<Row> yearlyAdditions = spark.sql("""
                SELECT
                    year_added,
                    SUM(CASE WHEN type = 'Movie'
                        THEN 1 ELSE 0 END) AS films,
                    SUM(CASE WHEN type = 'TV Show'
                        THEN 1 ELSE 0 END) AS series,
                    COUNT(*) AS total
                FROM netflix
                WHERE year_added IS NOT NULL
                GROUP BY year_added
                ORDER BY year_added ASC
                """);

        exportCSV(yearlyAdditions, "yearly_additions");

        // Statistique 8 : Evolution mensuelle des ajouts
        Dataset<Row> monthlyAdditions = spark.sql("""
                SELECT
                    DATE_FORMAT(date_added, 'yyyy-MM')
                        AS year_month,
                    SUM(CASE WHEN type = 'Movie'
                        THEN 1 ELSE 0 END) AS films,
                    SUM(CASE WHEN type = 'TV Show'
                        THEN 1 ELSE 0 END) AS series,
                    COUNT(*) AS total
                FROM netflix
                WHERE date_added IS NOT NULL
                GROUP BY DATE_FORMAT(date_added, 'yyyy-MM')
                ORDER BY year_month ASC
                """);

        exportCSV(monthlyAdditions, "monthly_additions");

        System.out.println(
                "\nExportation des 8 statistiques terminee !"
        );

    }
}
