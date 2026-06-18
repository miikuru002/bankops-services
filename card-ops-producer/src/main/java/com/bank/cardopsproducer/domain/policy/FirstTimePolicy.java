package com.bank.cardopsproducer.domain.policy;

import com.bank.cardopsproducer.api.dto.CardReplacementRequestDto;
import io.reactivex.rxjava3.core.Single;
import org.springframework.stereotype.Component;

@Component
public class FirstTimePolicy implements AttemptPolicy {
    @Override
    public Single<Integer> resolveAttempt(CardReplacementRequestDto dto) {
        return Single.just(1);
    }

    @Override
    public String name() {
        return "firstTimePolicy";
    }
}
