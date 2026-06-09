//
//  FuturePublisher.swift
//  KMPNativeCoroutinesCombine
//
//  Created by Rick Clephas on 28/06/2021.
//

import Combine
import Dispatch
import KMPNativeCoroutinesCore

/// Creates an `AnyPublisher` for the provided `NativeSuspend` that returns a `NativeFlow`.
/// - Parameter nativeSuspend: The native suspend function to await.
/// - Returns: A publisher that publishes the collected values.
public func createPublisher<Output, Failure: Error, Unit>(
    for nativeSuspend: @escaping NativeSuspend<NativeFlow<Output, Failure, Unit>, Failure, Unit>
) -> AnyPublisher<Output, Failure> {
    createPublisher(for: nativeSuspend, deliveryQueue: NativeFlowPublisherDefaults.deliveryQueue)
}

/// Creates an `AnyPublisher` for the provided `NativeSuspend` that returns a `NativeFlow`.
/// - Parameters:
///   - nativeSuspend: The native suspend function to await.
///   - deliveryQueue: The serial queue on which values and completions are delivered to downstream subscribers.
/// - Returns: A publisher that publishes the collected values.
public func createPublisher<Output, Failure: Error, Unit>(
    for nativeSuspend: @escaping NativeSuspend<NativeFlow<Output, Failure, Unit>, Failure, Unit>,
    deliveryQueue: DispatchQueue
) -> AnyPublisher<Output, Failure> {
    createFuture(for: nativeSuspend)
        .flatMap { createPublisher(for: $0, deliveryQueue: deliveryQueue) }
        .eraseToAnyPublisher()
}

/// Creates an `AnyPublisher` for the provided `NativeSuspend` that returns a `NativeFlow`.
/// - Parameter nativeSuspend: The native suspend function to await.
/// - Returns: A publisher that publishes the collected values.
public func createPublisher<Unit, Failure: Error>(
    for nativeSuspend: @escaping NativeSuspend<NativeFlow<Unit, Failure, Unit>, Failure, Unit>
) -> AnyPublisher<Void, Failure> {
    createPublisher(for: nativeSuspend, deliveryQueue: NativeFlowPublisherDefaults.deliveryQueue)
}

/// Creates an `AnyPublisher` for the provided `NativeSuspend` that returns a `NativeFlow`.
/// - Parameters:
///   - nativeSuspend: The native suspend function to await.
///   - deliveryQueue: The serial queue on which values and completions are delivered to downstream subscribers.
/// - Returns: A publisher that publishes the collected values.
public func createPublisher<Unit, Failure: Error>(
    for nativeSuspend: @escaping NativeSuspend<NativeFlow<Unit, Failure, Unit>, Failure, Unit>,
    deliveryQueue: DispatchQueue
) -> AnyPublisher<Void, Failure> {
    createFuture(for: nativeSuspend)
        .flatMap { createPublisher(for: $0, deliveryQueue: deliveryQueue) }
        .eraseToAnyPublisher()
}
