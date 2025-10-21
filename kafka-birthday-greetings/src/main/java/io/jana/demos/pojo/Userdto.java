package io.jana.demos.pojo;

import lombok.AllArgsConstructor;
import lombok.Data;

import java.time.LocalDate;


@Data
@AllArgsConstructor
public class Userdto {

    private String id;
    private String name;
    private LocalDate dob;
    private String emailId;


}
