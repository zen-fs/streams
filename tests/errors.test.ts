// SPDX-License-Identifier: LGPL-3.0-or-later
import * as streams from '@zenfs/streams';
import assert from 'node:assert/strict';
import * as native from 'node:stream';
import { suite, test } from 'node:test';

function messageOf(fn: () => unknown): string {
	try {
		fn();
	} catch (error) {
		return (error as Error).message;
	}
	assert.fail('expected an error');
}

function assertSameMessage(run: (module: typeof native) => unknown): void {
	assert.equal(
		messageOf(() => run(streams as unknown as typeof native)),
		messageOf(() => run(native))
	);
}

suite('Error messages match node:stream', () => {
	for (const highWaterMark of [-1, 1.5, NaN, 'abc', "it's", 10n]) {
		test(`ERR_INVALID_ARG_VALUE for highWaterMark ${String(highWaterMark)}`, () => {
			assertSameMessage(({ Readable }) => new Readable({ highWaterMark: highWaterMark as number }));
		});
	}

	for (const value of [-1, 1.5, 2 ** 60, -(2 ** 40)]) {
		test(`ERR_OUT_OF_RANGE for setDefaultHighWaterMark(${value})`, () => {
			assertSameMessage(({ setDefaultHighWaterMark }) => setDefaultHighWaterMark(false, value));
		});
	}

	test('ERR_OUT_OF_RANGE for take(-1)', () => {
		assertSameMessage(({ Readable }) => Readable.from([]).take(-1));
	});
});
