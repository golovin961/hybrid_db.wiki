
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

# Spark Streaming
**Spark Streaming** - расширение Spark API, обеспечивает масштабируемую высокопроизводительную отказоустойчивую обработку потоков данных. Данные могут поступать из многих источников (Кафка, Flume, Kinesis...) и могут быть обработаны с использованием сложных алгоритмов, выраженных с функциями высокого уровня как map, reduce, join и window. Обработанные данные можно отправить в файловые системы, базы данных. Возможно применять алгоритмы машинного обучения и обработки графиков Spark к потокам данных.
![Spark Streaming ](https://spark.apache.org/docs/latest/img/streaming-arch.png)
Внутренне это работает следующим образом. Spark Streaming получает входные потоки данных и делит данные на пакеты, которые затем обрабатываются механизмом Spark для генерации окончательного потока результатов в пакетах. 
![cells](https://spark.apache.org/docs/latest/img/streaming-flow.png)
Spark Streaming предоставляет высокоуровневую абстракцию, называемую дискретизированным потоком или DStream , которая представляет непрерывный поток данных. DStreams могут быть созданы либо из входных потоков данных из таких источников, как Kafka, Flume и Kinesis, либо путем применения высокоуровневых операций к другим DStreams. Внутри DStream представлен как последовательность RDD.
Точка входа - **JavaStreamingContext**. Пример:
    // Create a local StreamingContext with two working thread and batch interval of 1 second
    SparkConf conf = new SparkConf().setMaster("local[2]").setAppName("NetworkWordCount");
    JavaStreamingContext jssc = new JavaStreamingContext(conf, Durations.seconds(1));
    // Create a DStream that will connect to hostname:port, like localhost:9999
    JavaReceiverInputDStream<String> lines = jssc.socketTextStream("localhost", 9999);
    // Split each line into words
    JavaDStream<String> words = lines.flatMap(x -> Arrays.asList(x.split(" ")).iterator());
    // Count each word in each batch
    JavaPairDStream<String, Integer> pairs = words.mapToPair(s -> new Tuple2<>(s, 1));
    JavaPairDStream<String, Integer> wordCounts = pairs.reduceByKey((i1, i2) -> i1 + i2);

    // Print the first ten elements of each RDD generated in this DStream to the console
    wordCounts.print();
    jssc.start();              // Start the computation
    jssc.awaitTermination();   // Wait for the computation to terminate

Результат:
    # TERMINAL 1:
    # Running Netcat

    $ nc -lk 9999

    hello world
    ...
Что произошло:
Созданы объект JavaStreamingContext и локальный StreamingContext с двумя потоками.
С помощью StreamingContext создан DStream, который представляет потоковые данные из источника TCP, указанного как имя хоста (localhost) и порт (9999). Этот DStream представляет поток данных, которые будут получены от сервера данных. Каждая запись в этом потоке представляет собой строку текста. Затем строки разбиваются по пробелам на слова, flatMap является операцией DStream, которая создает новый DStream путем создания нескольких новых записей из каждой записи в исходном DStream. В этом случае каждая строка будет разбита на несколько слов, и поток слов будет представлен как words DStream. 
Далее мы хотим посчитать эти слова. Далее wordsDStream преобразуется (преобразование один в один) в DStream (word, 1)пар с использованием объекта PairFunction . Затем оно уменьшается, чтобы получить частоту слов в каждом пакете данных, используя объект Function2 . Наконец, word Counts.print()будет напечатано несколько отсчетов, генерируемых каждую секунду.
В одном терминале старт командой $ nc -lk 9999
Результаты для второго терминала:
     $ ./bin/run-example streaming.JavaNetworkWordCount localhost 9999
     ...
     -------------------------------------------
     Time: 1357008430000 ms
     -------------------------------------------
     (hello,1)
     (world,1)

***
# Источники
* [Spark SQL, DataFrames and Datasets Guide](https://spark.apache.org/docs/latest/sql-programming-guide.html)
* [Spark SQL](https://ru.bmstu.wiki/Spark_SQL)
* [Spark SQL](https://databricks.com/glossary/what-is-spark-sql)
* [Spark SQL - Introduction](https://www.tutorialspoint.com/spark_sql/spark_sql_introduction.htm)

* [Руководство по программированию Spark Streaming](https://spark.apache.org/docs/latest/streaming-programming-guide.html)

***
# useful links
* [How to use Spark SQL: A hands-on tutorial](https://opensource.com/article/19/3/apache-spark-and-dataframes-tutorial)
* [Scaling relational databases with Apache Spark SQL and DataFrames](https://opensource.com/article/19/3/sql-scale-apache-spark-sql-and-dataframes)


