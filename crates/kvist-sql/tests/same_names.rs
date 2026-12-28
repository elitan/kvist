//! Tables of the same name in different schemas, in one statement. The expected results are those of
//! PostgreSQL 18.

mod common;

use common::{q, run, sess, store};
use kvist_sql::Session;

const TABLES: &str = "CREATE SCHEMA sales; CREATE SCHEMA archive;
    CREATE TABLE sales.orders (id int PRIMARY KEY, customer int, total int, state text);
    CREATE TABLE archive.orders (id int PRIMARY KEY, customer int, total int, state text);
    CREATE TABLE orders (id int PRIMARY KEY, customer int, total int, state text);
    INSERT INTO sales.orders VALUES (1, 7, 10, 'new'), (2, 3, 20, 'new'), (3, 7, 30, 'new'),
        (4, 4, 40, 'new'), (9, 3, 90, 'new');
    INSERT INTO archive.orders VALUES (1, 7, 11, 'a'), (2, 7, 22, 'a'), (3, 4, 30, 'a'),
        (5, 3, 55, 'a'), (9, 9, 99, 'a');
    INSERT INTO orders VALUES (1, 7, 100, 'p'), (2, 7, 200, 'p'), (3, 4, 300, 'p');";

fn orders() -> Session {
    let mut s = sess(&store());
    run(&mut s, TABLES);
    s
}

#[test]
fn delete_only_deletes_the_rows_that_exist_in_the_other_table() {
    let mut s = orders();
    run(
        &mut s,
        "DELETE FROM sales.orders WHERE EXISTS (SELECT 1 FROM archive.orders
         WHERE archive.orders.id = sales.orders.id AND archive.orders.customer = 7)",
    );
    assert_eq!(
        q(&mut s, "SELECT id FROM sales.orders ORDER BY id"),
        "3;4;9"
    );
}
