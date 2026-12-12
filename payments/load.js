import http from "k6/http";
import { check, sleep } from "k6";
export const options = {
  vus: 8,
  duration: "20s",
  thresholds: { checks: ["rate==1"], http_req_failed: ["rate<0.01"] },
};
export default function () {
  const key = "load-" + Date.now() + "-" + __VU + "-" + __ITER;
  const pay = () =>
    http.post("http://api:8080/api/transfers", '{"cents":25}', {
      headers: { "Content-Type": "application/json", "Idempotency-Key": key },
    });
  const a = pay(),
    b = pay();
  check(a, {
    "posted once": (r) =>
      r.status === 200 &&
      b.status === 200 &&
      r.json("state") === "POSTED" &&
      r.json("id") === b.json("id"),
  });
  sleep(0.1);
}
