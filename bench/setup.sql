create table users(id int primary key, email text not null, city text, company_id int);
create table orders(id int primary key, user_id int, amount int not null, created_at int not null);
insert into users select i, 'u'||i, 'city'||(i % 5), i % 3 from generate_series(1, 20) i;
insert into orders select i, case when i % 5 = 0 then null else 1 + i % 20 end, i % 7, i from generate_series(1, 40) i;
create table many(id int primary key, user_id int, amount int not null);
insert into many select i, case when i % 5 = 0 then null else 1 + i % 20 end, i % 7 from generate_series(1, 10000) i;
create index on orders(user_id);
create index on many(user_id);
analyze;
