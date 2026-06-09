//
//  Publisher.swift
//  KMPNativeCoroutinesCombine
//
//  Created by Rick Clephas on 06/06/2021.
//

import Combine
import Dispatch
import Foundation
import KMPNativeCoroutinesCore

enum NativeFlowPublisherDefaults {
    static let deliveryQueue = DispatchQueue(
        label: "com.rickclephas.kmpnativecoroutines.nativeflow",
        qos: .userInitiated
    )
}

/// Creates an `AnyPublisher` for the provided `NativeFlow`.
/// - Parameter nativeFlow: The native flow to collect.
/// - Returns: A publisher that publishes the collected values.
public func createPublisher<Output, Failure: Error, Unit>(
    for nativeFlow: @escaping NativeFlow<Output, Failure, Unit>
) -> AnyPublisher<Output, Failure> {
    createPublisher(for: nativeFlow, deliveryQueue: NativeFlowPublisherDefaults.deliveryQueue)
}

/// Creates an `AnyPublisher` for the provided `NativeFlow`.
/// - Parameters:
///   - nativeFlow: The native flow to collect.
///   - deliveryQueue: The serial queue on which values and completions are delivered to downstream subscribers.
/// - Returns: A publisher that publishes the collected values.
public func createPublisher<Output, Failure: Error, Unit>(
    for nativeFlow: @escaping NativeFlow<Output, Failure, Unit>,
    deliveryQueue: DispatchQueue
) -> AnyPublisher<Output, Failure> {
    NativeFlowPublisher(nativeFlow: nativeFlow, deliveryQueue: deliveryQueue)
        .eraseToAnyPublisher()
}

/// Creates an `AnyPublisher` for the provided `NativeFlow`.
/// - Parameter nativeFlow: The native flow to collect.
/// - Returns: A publisher that publishes the collected values.
public func createPublisher<Unit, Failure: Error>(
    for nativeFlow: @escaping NativeFlow<Unit, Failure, Unit>
) -> AnyPublisher<Void, Failure> {
    createPublisher(for: nativeFlow, deliveryQueue: NativeFlowPublisherDefaults.deliveryQueue)
}

/// Creates an `AnyPublisher` for the provided `NativeFlow`.
/// - Parameters:
///   - nativeFlow: The native flow to collect.
///   - deliveryQueue: The serial queue on which values and completions are delivered to downstream subscribers.
/// - Returns: A publisher that publishes the collected values.
public func createPublisher<Unit, Failure: Error>(
    for nativeFlow: @escaping NativeFlow<Unit, Failure, Unit>,
    deliveryQueue: DispatchQueue
) -> AnyPublisher<Void, Failure> {
    NativeFlowPublisher(nativeFlow: nativeFlow, deliveryQueue: deliveryQueue)
        .map { _ in }
        .eraseToAnyPublisher()
}

internal struct NativeFlowPublisher<Output, Failure: Error, Unit>: Publisher {
    
    typealias Output = Output
    typealias Failure = Failure
    
    let nativeFlow: NativeFlow<Output, Failure, Unit>
    let deliveryQueue: DispatchQueue
    
    func receive<S>(subscriber: S) where S : Subscriber, Failure == S.Failure, Output == S.Input {
        let subscription = NativeFlowSubscription(
            nativeFlow: nativeFlow,
            deliveryQueue: deliveryQueue,
            subscriber: subscriber
        )
        subscriber.receive(subscription: subscription)
    }
}

internal final class NativeFlowSubscription<Output, Failure, Unit, S: Subscriber>: Subscription
where S.Input == Output, S.Failure == Failure {

  private let lock = NSLock()
  private let deliveryQueue: DispatchQueue
  private var nativeFlow: NativeFlow<Output, Failure, Unit>?
  private var nativeCancellable: NativeCancellable<Unit>?
  private var subscriber: S?
  private var demand: Subscribers.Demand = .none
  private var pendingNext: (() -> Unit)?
  private var finished = false
  private var cancelled = false

  init(
    nativeFlow: @escaping NativeFlow<Output, Failure, Unit>,
    deliveryQueue: DispatchQueue,
    subscriber: S
  ) {
    self.nativeFlow = nativeFlow
    self.deliveryQueue = deliveryQueue
    self.subscriber = subscriber
  }

  private func deliverItem(_ item: Output, next: @escaping () -> Unit) {
    deliveryQueue.async { [weak self] in
      guard let self else { return }

      let deliverTo: S?
      self.lock.lock()
      if self.cancelled || self.finished || self.subscriber == nil {
        self.lock.unlock()
        return
      }
      deliverTo = self.subscriber
      self.lock.unlock()

      let more = deliverTo?.receive(item) ?? .none

      var callNext: (() -> Unit)?
      self.lock.lock()
      if !self.cancelled && !self.finished {
        self.demand += more
        if self.demand > .none {
          callNext = next
        } else {
          self.pendingNext = next
        }
      }
      self.lock.unlock()

      if let callNext = callNext {
        _ = callNext()
      }
    }
  }

  private func deliverCompletion(_ completion: Subscribers.Completion<Failure>, to subscriber: S) {
    deliveryQueue.async {
      subscriber.receive(completion: completion)
    }
  }

  func request(_ newDemand: Subscribers.Demand) {
    var toStartFlow: NativeFlow<Output, Failure, Unit>?
    var toResumeNext: (() -> Unit)?

    lock.lock()
    defer { lock.unlock() }

    guard !cancelled, !finished else { return }

    demand += newDemand

    if demand > .none, let nxt = pendingNext {
      toResumeNext = nxt
      pendingNext = nil
    }

    if let nf = nativeFlow {
      toStartFlow = nf
      nativeFlow = nil
    }

    if let resume = toResumeNext {
      _ = resume()
      toResumeNext = nil
    }

    if let flow = toStartFlow {
      start(flow: flow)
    }
  }

  private func start(flow: @escaping NativeFlow<Output, Failure, Unit>) {
    nativeCancellable = flow(
      { [weak self] item, next, unit in
        guard let self else { return unit }

        self.lock.lock()
        if self.cancelled || self.finished || self.subscriber == nil {
          self.lock.unlock()
          return unit
        }

        if self.demand == .none {
          self.pendingNext = next
          self.lock.unlock()
          return unit
        }

        self.demand -= 1
        self.lock.unlock()

        self.deliverItem(item, next: next)
        return unit
      }, { [weak self] maybeError, unit in
        guard let self else { return unit }

        var finishWith: Subscribers.Completion<Failure>?
        var toNotify: S?

        self.lock.lock()
        if !self.cancelled && !self.finished {
          toNotify = self.subscriber
          self.subscriber = nil
          self.finished = true
          finishWith = (maybeError != nil) ? .failure(maybeError!) : .finished
        }
        self.lock.unlock()

        if let sub = toNotify, let completion = finishWith {
          self.deliverCompletion(completion, to: sub)
        }
        return unit
      }, { [weak self] cancellationError, unit in
        guard let self else { return unit }

        var toNotify: S?

        self.lock.lock()
        if !self.cancelled && !self.finished {
          toNotify = self.subscriber
          self.subscriber = nil
          self.finished = true
        }
        self.lock.unlock()

        if let sub = toNotify {
          self.deliverCompletion(.failure(cancellationError), to: sub)
        }
        return unit
      }
    )
  }

  func cancel() {
    var toCancel: NativeCancellable<Unit>?

    lock.lock()
    if cancelled {
      lock.unlock()
      return
    }
    cancelled = true
    toCancel = nativeCancellable
    nativeCancellable = nil
    subscriber = nil
    pendingNext = nil
    nativeFlow = nil
    lock.unlock()

    _ = toCancel?()
  }
}
