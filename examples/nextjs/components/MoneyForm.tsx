"use client";

import { useActionState, useEffect } from "react";
import { useRouter } from "next/navigation";
import { depositAction, withdrawAction, type ActionState } from "@/app/actions";

export interface MoneyFormProps {
  readonly accountId: string;
  readonly kind: "deposit" | "withdraw";
}

export function MoneyForm({ accountId, kind }: MoneyFormProps) {
  const action = kind === "deposit" ? depositAction : withdrawAction;
  const [state, formAction, pending] = useActionState(action, {} as ActionState);
  const router = useRouter();

  useEffect(() => {
    if (state.success) {
      router.refresh();
    }
  }, [state.success, router]);

  return (
    <form action={formAction} className={`money-form money-form--${kind}`}>
      <input type="hidden" name="accountId" value={accountId} />
      <input
        name="amount"
        placeholder={kind === "deposit" ? "Deposit" : "Withdraw"}
        inputMode="decimal"
        pattern="\d+(\.\d{1,2})?"
        aria-label={kind === "deposit" ? "Deposit amount" : "Withdraw amount"}
        required
      />
      <button className={`button button--${kind}`} disabled={pending}>
        {pending ? "…" : kind === "deposit" ? "Deposit" : "Withdraw"}
      </button>
      {state.error ? (
        <p className="form-error" role="alert">
          {state.error}
        </p>
      ) : null}
    </form>
  );
}
