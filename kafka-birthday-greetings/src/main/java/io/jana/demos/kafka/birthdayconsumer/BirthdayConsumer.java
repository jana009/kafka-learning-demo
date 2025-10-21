package io.jana.demos.kafka.birthdayconsumer;

import io.jana.demos.pojo.Userdto;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import tools.jackson.databind.ObjectMapper;


import java.time.Duration;
import java.util.Collections;
import java.util.Properties;

public class BirthdayConsumer {


    static final Logger log = LoggerFactory.getLogger(BirthdayConsumer.class.getName());

    static Userdto jsonUserParser(String user){

        ObjectMapper objectMapper = new ObjectMapper();
        Userdto userdto = objectMapper.readValue(user,Userdto.class);
        return userdto;

    }

    public static void main(String[] args) {


        Properties properties = new Properties();
        properties.setProperty("bootstrap.servers","PLAINTEXT://172.31.23.120:9092");
        // properties.setProperty("bootstrap.servers","localhost:9092");
        properties.setProperty("key.deserializer", StringDeserializer.class.getName());
        properties.setProperty("value.deserializer", StringDeserializer.class.getName());
        properties.setProperty("group.id","consumer-birthday-greetings-demo");
        properties.put("enable.auto.commit", "true");
        properties.setProperty("auto-offset-reset","earliest");

        KafkaConsumer<String,String> consumer = new KafkaConsumer<>(properties);
        consumer.subscribe(Collections.singleton("birthday-greetings"));

        final Thread mainThread = Thread.currentThread();
        Runtime.getRuntime().addShutdownHook(new Thread(){
            @Override
            public void run() {
                consumer.wakeup();
                try{
                    mainThread.join();
                }catch (InterruptedException e){
                    e.printStackTrace();
                }
            }
        });

        try(consumer){

            while (true){
                ConsumerRecords<String,String> consumerRecords = consumer.poll(Duration.ofMillis(5000));

                for (ConsumerRecord<String,String> record:consumerRecords){
                    log.info("Printing the consumer {}", record);
                    Userdto userdto = jsonUserParser(record.value());
                }
            }

        } catch (Exception e) {
            throw new RuntimeException(e);
        }




    }


}
