export const DEFAULT_MAX_RECONNECT_ATTEMPTS = 5;

export type ReconnectState = {
  status: "idle" | "retrying" | "exhausted";
  attempt: number;
  maxAttempts: number;
};

export class ReconnectPolicy {
  private attempt = 0;
  private exhausted = false;

  constructor(
    private readonly maxAttempts = DEFAULT_MAX_RECONNECT_ATTEMPTS,
  ) {
    if (!Number.isInteger(maxAttempts) || maxAttempts < 1) {
      throw new Error("maxAttempts 必须是大于 0 的整数");
    }
  }

  snapshot(): ReconnectState {
    return {
      status: this.exhausted ? "exhausted" : this.attempt > 0 ? "retrying" : "idle",
      attempt: this.attempt,
      maxAttempts: this.maxAttempts,
    };
  }

  beginAttempt(): ReconnectState {
    if (this.attempt >= this.maxAttempts) {
      this.exhausted = true;
      return this.snapshot();
    }

    this.attempt += 1;
    this.exhausted = false;
    return this.snapshot();
  }

  reset(): ReconnectState {
    this.attempt = 0;
    this.exhausted = false;
    return this.snapshot();
  }
}
