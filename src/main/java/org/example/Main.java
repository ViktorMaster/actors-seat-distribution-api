package org.example;

import com.typesafe.config.Config;
import com.typesafe.config.ConfigFactory;
import org.apache.pekko.actor.typed.ActorSystem;

public class Main {

    public static void main(String[] args) {
        Config config = ConfigFactory.load();
        ActorSystem.create(Bootstrap.create(), "seat-allocation-system", config);
    }
}