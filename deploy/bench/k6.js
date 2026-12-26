// The same load as `check bench`, made by k6, to check that our own generator
// reports a similar latency.
import grpc from 'k6/net/grpc';
import exec from 'k6/execution';
import encoding from 'k6/encoding';
import { check } from 'k6';

export const options = {
  scenarios: {
    submit: {
      executor: 'constant-arrival-rate',
      rate: Number(__ENV.RATE), timeUnit: '1s', duration: __ENV.LENGTH,
      preAllocatedVUs: 200, maxVUs: 2000,
    },
  },
  summaryTrendStats: ['med', 'p(95)', 'p(99)', 'max'],
  thresholds: { checks: ['rate==1'], dropped_iterations: ['count==0'] },
};

const client = new grpc.Client();
client.load(['/proto'], 'jobqueue/v1/jobqueue.proto');
let connected = false;

export default function () {
  if (!connected) {
    client.connect('api:50051', { plaintext: true });
    connected = true;
  }
  const i = exec.scenario.iterationInTest;
  const reply = client.invoke('jobqueue.v1.JobQueueService/SubmitJob', {
    tenant_id: `k6-${i % (Number(__ENV.RATE) / 50)}`, type: 'checksum', idempotency_key: `${i}`, priority: (i % 3) + 1,
    payload: encoding.b64encode(`{"seed":${i},"size_bytes":4096}`),
  });
  check(reply, { accepted: (r) => r && r.status === grpc.StatusOK });
}
