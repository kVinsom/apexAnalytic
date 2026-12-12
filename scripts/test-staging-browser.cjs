const assert = require('node:assert/strict');
const { chromium } = require('playwright');

async function main() {
    const sites = process.argv.slice(2);
    assert.equal(sites.length, 2, 'Supply the two staging site origins');
    const browser = await chromium.launch();
    try {
        for (const site of sites) {
            const origin = new URL(site);
            const endpoint = new URL('/telemetry/frontend', origin).href;
            const page = await browser.newPage();
            try {
                const response = await page.goto(origin.href);
                assert.equal(response.status(), 200, origin.href);
                const outcomes = ['error', 'unhandledrejection'].map(kind =>
                    page.waitForResponse(result =>
                        result.url() === endpoint && result.request().method() === 'POST' &&
                        result.request().postDataJSON()?.kind === kind
                    ).then(result => assert.equal(result.status(), 204, origin.href + ' ' + kind))
                );
                await Promise.all([...outcomes, page.getByRole('button', { name: 'Exercise browser telemetry' }).click()]);
                console.log(origin.href + ' accepted both browser reports');
            } finally {
                await page.close();
            }
        }
    } finally {
        await browser.close();
    }
}

main().catch(error => {
    console.error(error.message);
    process.exitCode = 1;
});
