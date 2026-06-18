package com.bank.cardopsproducer.domain.model;

import lombok.*;

@Getter
@Setter
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class CardReplacementEvent {
    private String eventId;
    private String requestId;
    private String customerId;
    private String cardPANMasked;
    private String reasonCode;
    private String priority;
    private String branchCode;
    private String deliveryAddress;
    private Long requestedAt;
    private Integer attemptNumber;    // 1 o 2
    private String correlationId;
    private String status;
}
