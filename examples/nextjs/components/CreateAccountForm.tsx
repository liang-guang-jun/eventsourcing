"use client";

import { useActionState } from "react";
import { createAccountAction, type ActionState } from "@/app/actions";

const initialState: ActionState = {};

export function CreateAccountForm() {
  const [state, formAction, pending] = useActionState(createAccountAction, initialState);

  return (
    <form action={formAction} className="form create-form">
      <div className="create-form__fields">
        <div className="field">
          <label htmlFor="owner">Owner</label>
          <input
            id="owner"
            name="owner"
            placeholder="e.g. Alice"
            maxLength={80}
            autoComplete="off"
            required
          />
        </div>
        <div className="field">
          <label htmlFor="initial">Opening balance</label>
          <div className="input-with-prefix">
            <span aria-hidden="true">$</span>
            <input
              id="initial"
              name="initial"
              defaultValue="0.00"
              inputMode="decimal"
              pattern="\d+(\.\d{1,2})?"
              required
            />
          </div>
        </div>
      </div>
      <button className="button button--primary" disabled={pending}>
        {pending ? "Creating…" : "Create account"}
      </button>
      {state.error ? (
        <p className="form-error" role="alert">
          {state.error}
        </p>
      ) : null}
    </form>
  );
}
