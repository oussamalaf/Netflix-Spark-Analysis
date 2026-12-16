
package com.netflix;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;

public class SQLAnalyzer {

    // Creation des vues temporaires
    public static void createViews(Dataset<Row> data) {

        System.out.println("\n===== CREATION DES VUES SQL =====");

        SparkSession spark = data.sparkSession();

        // Vue principale
        data.createOrReplaceTempView("netflix");

        // Vue des pays de production
        spark.sql("""
                SELECT DISTINCT show_id, TRIM(country_name) AS country
                FROM netflix
                LATERAL VIEW EXPLODE(
                    SPLIT(country, ',')
                ) countries AS country_name
                WHERE TRIM(country_name) <> 'Unknown'
                  AND TRIM(country_name) <> ''
                """)
                .createOrReplaceTempView("netflix_countries");

        // Vue contenant uniquement les films
        spark.sql("""
                SELECT *
                FROM netflix
                WHERE type = 'Movie'
                  AND duration_minutes IS NOT NULL
                  AND duration_minutes > 0
                """)
                .createOrReplaceTempView("netflix_movies");

        System.out.println("Vue netflix creee !");
        System.out.println("Vue netflix_countries creee !");
        System.out.println("Vue netflix_movies creee !");
    }

    // Requete SQL 1 : Nombre de films et de series
    public static void queryContentCount(SparkSession spark) {

        System.out.println(
                "\n===== SQL 1 : FILMS ET SERIES ====="
        );

        String query = """
                SELECT type, COUNT(*) AS total
                FROM netflix
                GROUP BY type
                ORDER BY total DESC
                """;

        spark.sql(query).show(false);
    }

    // Requete SQL 2 : Top 10 des annees
    public static void queryReleaseYears(SparkSession spark) {

        System.out.println(
                "\n===== SQL 2 : TOP 10 ANNEES DE SORTIE ====="
        );

        String query = """
                SELECT release_year, COUNT(*) AS total
                FROM netflix
                WHERE release_year IS NOT NULL
                GROUP BY release_year
                ORDER BY total DESC, release_year DESC
                LIMIT 10
                """;

        spark.sql(query).show(false);
    }

    // Requete SQL 3 : Classifications d'age
    public static void queryRatings(SparkSession spark) {

        System.out.println(
                "\n===== SQL 3 : CLASSIFICATIONS D'AGE ====="
        );

        String query = """
                SELECT rating, COUNT(*) AS total
                FROM netflix
                WHERE rating IS NOT NULL
                  AND rating <> 'Unknown'
                GROUP BY rating
                ORDER BY total DESC, rating ASC
                """;

        spark.sql(query).show(100, false);
    }

    // Requete SQL 4 : Top 10 des pays
    public static void queryTopCountries(SparkSession spark) {

        System.out.println(
                "\n===== SQL 4 : TOP 10 PAYS ====="
        );

        String query = """
                SELECT country, COUNT(*) AS total
                FROM netflix_countries
                GROUP BY country
                ORDER BY total DESC, country ASC
                LIMIT 10
                """;

        spark.sql(query).show(false);
    }

    // Requete SQL 5 : Statistiques des durees
    public static void queryAverageDuration(
            SparkSession spark) {

        System.out.println(
                "\n===== SQL 5 : DUREE MOYENNE DES FILMS ====="
        );

        String query = """
                SELECT
                    COUNT(*) AS nombre_films,
                    ROUND(AVG(duration_minutes), 2)
                        AS duree_moyenne,
                    MIN(duration_minutes) AS duree_min,
                    MAX(duration_minutes) AS duree_max,
                    ROUND(STDDEV_POP(duration_minutes), 2)
                        AS ecart_type
                FROM netflix_movies
                """;

        spark.sql(query).show(false);
    }
}
