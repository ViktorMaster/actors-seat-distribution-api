package org.example.persistence;

import com.typesafe.config.Config;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;

import javax.sql.DataSource;

public final class Database {

    private Database() {}

    // Dedicated HikariCP pool for the relational layer, kept separate from the Pekko journal's pool.
    public static DataSource create(Config config) {
        Config db = config.getConfig("pekko-persistence-jdbc.shared-databases.slick.db");
        Config pool = config.getConfig("app.db");
        HikariConfig hk = new HikariConfig();
        hk.setJdbcUrl(db.getString("url"));
        hk.setUsername(db.getString("user"));
        hk.setPassword(db.getString("password"));
        hk.setDriverClassName("org.postgresql.Driver");
        hk.setMaximumPoolSize(pool.getInt("max-pool-size"));
        hk.setMinimumIdle(pool.getInt("min-idle"));
        hk.setConnectionTimeout(pool.getDuration("connection-timeout").toMillis());
        hk.setPoolName("app-relational");
        return new HikariDataSource(hk);
    }
}