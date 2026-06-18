package com.bank.cardopsproducer.domain.port;

import io.reactivex.rxjava3.core.Single;

import java.time.Duration;

public interface AttemptStateRepository {
    Single<Boolean> existsByRequestId(String requestId);
    Single<Boolean> saveFirstAttempt(String requestId);
}
