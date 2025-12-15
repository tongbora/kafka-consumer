package com.tongbora.kafkaconsumer.domain;

import lombok.*;


@Getter
@Setter
@AllArgsConstructor
@NoArgsConstructor
public class UserEvent {
    private String id;
    private String name;
    private String age;
}