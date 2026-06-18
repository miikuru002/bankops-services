package com.bank.cardopsproducer.domain.policy;

import com.bank.cardopsproducer.api.dto.CardReplacementRequestDto;
import io.reactivex.rxjava3.core.Single;

public interface AttemptPolicy {
    Single<Integer> resolveAttempt(CardReplacementRequestDto dto);
    String name();
}

