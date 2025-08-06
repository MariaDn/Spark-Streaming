CREATE KEYSPACE IF NOT EXISTS wiki 
WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1};

CREATE TABLE IF NOT EXISTS wiki.page_creations (
    user_id text,
    domain text,
    created_at timestamp,
    page_title text,
    PRIMARY KEY ((user_id), created_at)
);
