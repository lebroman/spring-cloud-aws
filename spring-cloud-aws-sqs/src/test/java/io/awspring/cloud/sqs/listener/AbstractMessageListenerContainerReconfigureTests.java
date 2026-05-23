/*
 * Copyright 2013-2025 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *      https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.awspring.cloud.sqs.listener;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatNoException;

import org.junit.jupiter.api.Test;

/**
 * Tests for {@link AbstractMessageListenerContainer#reconfigure} and
 * {@link AbstractMessageListenerContainer#configure}.
 */
@SuppressWarnings("unchecked")
class AbstractMessageListenerContainerReconfigureTests {

	private static AbstractMessageListenerContainer<Object, SqsContainerOptions, SqsContainerOptionsBuilder> stoppedContainer() {
		return new AbstractMessageListenerContainer<>(SqsContainerOptions.builder().build()) {
		};
	}

	@Test
	void configure_whenNotRunning_updatesOptions() {
		var container = stoppedContainer();
		container.configure(opts -> opts.maxConcurrentMessages(20).maxMessagesPerPoll(5));
		assertThat(container.getContainerOptions().getMaxConcurrentMessages()).isEqualTo(20);
		assertThat(container.getContainerOptions().getMaxMessagesPerPoll()).isEqualTo(5);
	}

	@Test
	void configure_whenNotRunning_doesNotThrow() {
		var container = stoppedContainer();
		// maxConcurrentMessages must be >= maxMessagesPerPoll — use valid values
		assertThatNoException()
				.isThrownBy(() -> container.configure(opts -> opts.maxConcurrentMessages(20).maxMessagesPerPoll(5)));
	}

	@Test
	void reconfigure_whenNotRunning_updatesOptions() {
		var container = stoppedContainer();
		container.reconfigure(opts -> opts.maxConcurrentMessages(15).maxMessagesPerPoll(5));
		assertThat(container.getContainerOptions().getMaxConcurrentMessages()).isEqualTo(15);
		assertThat(container.getContainerOptions().getMaxMessagesPerPoll()).isEqualTo(5);
	}

	@Test
	void reconfigure_updatesAllSpecifiedOptions() {
		var container = stoppedContainer();
		container.reconfigure(opts -> opts.maxConcurrentMessages(8).maxMessagesPerPoll(4).autoStartup(false));
		SqsContainerOptions opts = container.getContainerOptions();
		assertThat(opts.getMaxConcurrentMessages()).isEqualTo(8);
		assertThat(opts.getMaxMessagesPerPoll()).isEqualTo(4);
		assertThat(opts.isAutoStartup()).isFalse();
	}

	@Test
	void reconfigure_calledMultipleTimes_accumulatesChanges() {
		var container = stoppedContainer();
		container.reconfigure(opts -> opts.maxConcurrentMessages(10).maxMessagesPerPoll(5));
		container.reconfigure(opts -> opts.maxConcurrentMessages(20).maxMessagesPerPoll(10));
		assertThat(container.getContainerOptions().getMaxConcurrentMessages()).isEqualTo(20);
		assertThat(container.getContainerOptions().getMaxMessagesPerPoll()).isEqualTo(10);
	}

}
