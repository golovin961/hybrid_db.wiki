
# Spark SQL
**Spark SQL** – расширение Apache Spark для обработки структурированных данных. Позволяет использовать преимущества реляционной обработки данных (например, декларативные запросы и оптимизированное хранилище)
## Dataset & DataFrame
**Dataset** – распределенный набор данных. Интерфейс Dataset добавлен для обеспечения преимуществ RDD (таких как строгая типизация, возможность использовать лямбда-функции) совместно с преимуществами механизма выполнения Spark SQL. Доступен в Scala и Java.

**DataFrame** – это Dataset, представленный именованными столбцами. DataFrame – это аналог таблицы в реляционной базе данных. DataFrame может быть создан из большого количества источников: csv-файлов, таблиц в Hive, внешних баз данных или существующих RDD. DataFrame доступен из Scala, Java, Python и R.

## Архитектура
Spark SQL состоит из трех основных элементов:
* **Программный API**. Spark поддерживает Scala, Java, Python и R. Spark SQL поддерживает синтаксис HiveQL, включая Hive SerDes и UDF, предоставляя доступ к хранилищу Hive.[Источник 2]
* **SchemaRDD**. Поскольку Spark SQL работает со схемами, таблицами и записями, можно использовать SchemaRDD в качестве временной таблицы.
* **Источники данных**. Spark SQL в качестве источников данных использует JSON, Parquet, HIVE-таблицы или Cassandra. 
![s_sql_](https://www.tutorialspoint.com/spark_sql/images/spark_sql_architecture.jpg)
## Фичи Spark SQL
* **Интеграция** - легко смешивать SQL-запросы с программами Spark. Spark SQL позволяет запрашивать структурированные данные в виде распределенного набора данных (RDD) в Spark со встроенными API-интерфейсами в Python, Scala и Java. Такая тесная интеграция позволяет легко выполнять запросы SQL вместе со сложными аналитическими алгоритмами.
* **Унифицированный доступ к данным** - загрузка и запрос данных из различных источников. RDD-схемы обеспечивают единый интерфейс для эффективной работы со структурированными данными, включая таблицы Apache Hive, файлы паркета и файлы JSON.
* **Совместимость Hive** - запускать неизмененные запросы Hive на существующих складах. Spark SQL повторно использует внешний интерфейс Hive и MetaStore, обеспечивая полную совместимость с существующими данными Hive, запросами и пользовательскими функциями. Просто установите его вместе с Hive.
* **Стандартное подключение** - подключение через JDBC или ODBC.
* **Масштабируемость** - используйте один и тот же движок для интерактивных и длинных запросов. Spark SQL использует модель RDD для поддержки отказоустойчивости в середине запроса, позволяя также масштабироваться для больших заданий. 
## Работа с Spark SQL
### Точка входа
Класс **SparkSession** - точка входа:

    import org.apache.spark.sql.SparkSession;

    SparkSession_ _spark=SparkSession

    .builder()

    .appName("Java Spark SQL basic example")

    .config("spark.some.config.option", "some-value")

    .getOrCreate();

### Источники данных
Spark SQL поддерживает работу с различными источниками данных посредством интерфейса DataFrame. DataFrame используют при реляционных преобразованиях, а также для создания временного представления. Регистрация DataFrame'а как временного представления позволяет применять к таким данным SQL-запросы.
По умолчанию источником данных является Parquet.
     import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;

     Dataset<Row> df = spark.read().json("examples/src/main/resources/people.json");

     // Displays the content of the DataFrame to stdout
     df.show();
### Операции над данными
DataFrame предоставляет предметно-ориентированный язык для работы со структурированными данными.

    // col("...") is preferable to df.col("...")
    import static org.apache.spark.sql.functions.col;

    // Print the schema in a tree format
    df.printSchema();

    // Select only the "name" column
    df.select("name").show();

    // Select everybody, but increment the age by 1
    df.select(col("name"), col("age").plus(1)).show();

    // Select people older than 21
    df.filter(col("age").gt(21)).show();

    // Count people by age
    df.groupBy("age").count().show();

### SQL-запросы
Функция _sql_ позволяет выполнять SQL-запросы из приложения. Существует возможность применять SQL-запросы напрямую к файлам.

    import org.apache.spark.sql.Dataset;
    import org.apache.spark.sql.Row;

    // Register the DataFrame as a SQL temporary view
    df.createOrReplaceTempView("people");

    Dataset<Row> sqlDF = spark.sql("SELECT * FROM people");
    sqlDF.show();

***
## Источники
* [Spark SQL, DataFrames and Datasets Guide](https://spark.apache.org/docs/latest/sql-programming-guide.html)
* [Spark SQL](https://ru.bmstu.wiki/Spark_SQL)
* [Spark SQL](https://databricks.com/glossary/what-is-spark-sql)
* [Spark SQL - Introduction](https://www.tutorialspoint.com/spark_sql/spark_sql_introduction.htm)

***
## useful links
* [How to use Spark SQL: A hands-on tutorial](https://opensource.com/article/19/3/apache-spark-and-dataframes-tutorial)
* [Scaling relational databases with Apache Spark SQL and DataFrames](https://opensource.com/article/19/3/sql-scale-apache-spark-sql-and-dataframes)


