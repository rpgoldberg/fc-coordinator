// The planner gives the same answer as before its loops were indexed and sliced: 300 made-up pairs of
// lists (./randomLists.ts), compared with the answers of the planner at 6b73cfc. Kept as digests, ten
// pairs each, so the old code need not live here. A digest covers both plans of a pair and the frames,
// every order included. A change that means to alter a plan makes these anew, and says so.
import { createHash } from 'node:crypto';
import { describe, expect, it } from 'vitest';
import * as plan from '../../src/import/plan.js';
import * as replay from '../../src/import/replay.js';
import { planPair } from './randomLists.js';

const AT_6B73CFC = [
  '2ead6c0e322b3135',
  '6d0166611250c035',
  '51a14a178c248e8b',
  '1daf48f8f29bc560',
  '64e5e3a8b655fbb9',
  'd832a38606c52d92',
  'd28222723e26bd02',
  '1da86d619c833e60',
  '5f7eac8f6d0dfcc7',
  '1c7e8148297ca5db',
  'b0f9e7191bd27ccf',
  '723b8e77bf1c7a46',
  '6ab77a19ad344a24',
  '7cce6b3428679998',
  'd92d5b2b4a51c633',
  '3244755d743d33d1',
  'b5e16af47e1278af',
  '1fe270c321179c99',
  '0d533069670e13e7',
  '3a2392a0eceec1ef',
  '6bdaf53c06fe2826',
  '0c029339af76da81',
  '6d5524edccb01a5f',
  '960bb98d7f5b12b5',
  '7c01343785493e5b',
  '27a41591b78f7a5a',
  'f8bc662e527d2381',
  '843ff3a5af03bc0e',
  'b2321dc23ef8a0b1',
  '31f3f6383b70ff03',
];

describe('the plan of 300 random pairs is the plan of 6b73cfc', () => {
  it.each(AT_6B73CFC.map((digest, group) => ({ digest, from: group * 10 })))('pairs from $from', ({ digest, from }) => {
    const h = createHash('sha256');
    for (let seed = from; seed < from + 10; seed += 1) h.update(planPair(seed, { planImport: plan.planImport, frameBefores: replay.frameBefores }));
    expect(h.digest('hex').slice(0, 16)).toBe(digest);
  });
});
