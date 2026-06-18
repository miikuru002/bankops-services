package com.bank.cardopsproducer.api.dto;

import jakarta.validation.constraints.NotBlank;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.Instant;

@Data
@NoArgsConstructor
public class CardReplacementRequestDto {
    @NotBlank
    private String requestId;

    @NotBlank
    private String customerId;

    @NotBlank
    private String cardPANMasked; // 4111********1111

    @NotBlank
    private String reasonCode;    // LOST/DAMAGED/UPGRADE

    @NotBlank
    private String priority;      // HIGH/NORMAL

    @NotBlank
    private String branchCode;

    @NotBlank
    private String deliveryAddress;

    private Instant requestedAt = Instant.now();

    @NotBlank
    private String correlationId;

    @NotBlank
    private String status;        // REQUESTED/VALIDATED/...
}

