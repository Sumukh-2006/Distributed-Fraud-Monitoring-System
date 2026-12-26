# Running the live site from another account

Use this when one Azure for Students credit runs out. It takes about 15 minutes, most of it waiting.
Nobody shares a login: each person signs in to their own account on their own computer.

## You need

- An active Azure for Students account
- `az`, `git` and `ssh` on your computer (on a Mac: `brew install azure-cli`)

## Steps

1. Sign in: `az login`
2. Get the code: `git clone https://github.com/Sumukh-2006/Distributed-Fraud-Monitoring-System.git && cd Distributed-Fraud-Monitoring-System`
3. Turn on Azure's machine and network services, once per account:
   `az provider register -n Microsoft.Compute && az provider register -n Microsoft.Network`
4. Check your limit. You need 4 cores for the machine's family:
   `az vm list-usage -l indiasouthcentral -o table | grep -E 'Total Regional|DASv4'`
   If the region is refused, choose one your account allows and set `AZURE_REGION` in the next step.
5. Settings: `cp deploy/.env.example deploy/.env`, then set `SITE_NAME` to a name nobody else uses.
6. Create: `deploy/azure.sh create`. It prints the address when the site answers.
7. Look at it: `deploy/azure.sh status`. On the site, the Live page should say "Live" and count payments.
8. The previous owner runs `deploy/azure.sh destroy`, so their account stops paying.

## Publish a new version

The machine fetches and builds the version named in `/etc/fraud.env` (normally `main`) every time it starts. After merging to `main`, start it
again, or update it while it runs:

```bash
deploy/azure.sh ssh "sudo systemctl restart fraud"
```

It is deliberately not automatic: a cloud login stored in GitHub would be one more secret to protect, for a machine that is usually off.

## Costs

| State | Cost |
|---|---|
| On | about $0.19 an hour |
| Stopped (`azure.sh stop`) | about $5 a month for the disk |
| Destroyed (`azure.sh destroy`) | nothing |

Azure has no automatic nightly switch-off in Hyderabad, so **stop or destroy the machine after every demo**.

## What moves and what does not

The code and the trained model are in the repository. Payments are generated again at the first start, with the
last 14 days filled in. Stored scores from the old machine do not move; the site shows new ones within a minute.

## Keeping the same address

The address contains the Azure region and your `SITE_NAME`. To keep one address across accounts, use DuckDNS: set
`USE_DUCKDNS=yes`, use the DuckDNS name as `SITE_NAME`, and put `DUCKDNS_TOKEN=...` in the file named by
`SECRETS_FILE`. Whoever holds the token controls the address, so pass it on privately and never commit it.
