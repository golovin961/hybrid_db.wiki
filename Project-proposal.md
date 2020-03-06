# SQL Engine for Hybrid Database
## Introduction
Most of Modern NoSQL databases has its own query language and a good in solving one type of problem. SQL is still most popular query language. Some NoSQL databases start to provide SQL interface with various limitations. Usually, no “joins”. ElasticSearch or MongoDB use JSON/REST base languages. Graph databases are focused on graph traversals (“joins”) and provide its own languages like Gremlin. Gremlin is a part of TinkerPop framework. SQL extensions with graph traversal features (Cypher). The new standard is GQL.
## Open Questions
Do community need such extensions and new languages?
Is there any universal language that is better than SQL? Could GQL or other query language replace it in general usage?
Could we combine two or more database engines to take best of each in new hybrid database? See Dremio project as example.
Development Plan
Build prototype of the hybrid database system. It should be suitable for testing various ideas about Hybrid databases. The prototype should be able to run on single server as a single JVM. The source codes should have integration tests that could connect to any of the part of the system.
## Requirements:

1. Github repository with all sources and documentation
2. The system include embedded versions of: TinkerPop, ElasticSearch, SparkSQL and Dremio
3. The system is able to synchronize data in all 4 storages.
4. Dataset to load: https://www.kaggle.com/usdot/flight-delays
5. Example queries and integration test cover all query languages.

## References
* https://gql.today/,  gqlstandards.org GQL language
* http://tinkerpop.apache.org/docs/current/reference/ Gremlin Language
* https://neo4j.com/developer/cypher-basics-i/ Cypher
* https://www.elastic.co/guide/en/elasticsearch/reference/current/query-dsl-query-string-query.html Elastic search language
* https://www.elastic.co/what-is/elasticsearch-sql Elastic SQL interface
* https://www.dremio.com/ 
