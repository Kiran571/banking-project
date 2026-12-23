package com.banking.accountservice.dto;

import com.banking.accountservice.entity.AcountType;
import jakarta.validation.constraints.Email;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Positive;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.math.BigDecimal;

@Data
@NoArgsConstructor
@AllArgsConstructor
public class CreateAccountRequest {


    @NotBlank(message = "Account holder name must not be blank")
    private String accountHolderName;

    @NotBlank(message = "Email is required")
    @Email(message = "invalid email format")
    private String email;


    @NotNull(message = "Phone number is required")
    private String phone;

    @NotNull(message = "account type is required")
    private AcountType acountType;

    @NotBlank(message = "Email is required")
    @Positive(message = "Initial deposit may be positive")
    private BigDecimal initialDeposit;


}
