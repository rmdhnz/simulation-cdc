-- Jalankan pada database lab_dst dengan akun yang dapat membuat tabel.
CREATE TABLE public.transactions (
    transaction_id uuid PRIMARY KEY,
    account_number text NOT NULL,
    destination_account_number text,
    transaction_type text NOT NULL,
    amount bigint NOT NULL,
    currency text NOT NULL,
    status text NOT NULL,
    description text NOT NULL,
    created_at timestamptz NOT NULL,
    updated_at timestamptz NOT NULL
);

GRANT USAGE ON SCHEMA public TO cdc_agent;
GRANT SELECT, INSERT, UPDATE, DELETE ON public.transactions TO cdc_agent;
