// ==UserScript==
// @name         ibkr-steuer XML export
// @namespace    https://github.com/KonvexInvestment/ibkr-steuer
// @version      0.3.10
// @description  Create or reuse an IBKR Activity Flex Query and export selected years as XML with the year in each filename.
// @match        https://*.interactivebrokers.com/*
// @match        https://*.interactivebrokers.co.uk/*
// @match        https://*.interactivebrokers.ie/*
// @match        https://*.interactivebrokers.eu/*
// @match        https://*.interactivebrokers.ca/*
// @match        https://*.interactivebrokers.com.au/*
// @match        https://*.interactivebrokers.com.hk/*
// @grant        GM_deleteValue
// @grant        GM_getValue
// @grant        GM_openInTab
// @grant        GM_registerMenuCommand
// @grant        GM_setValue
// @grant        unsafeWindow
// @run-at       document-idle
// @noframes
// ==/UserScript==

(() => {
    'use strict';

    const queryRevision = 2;
    const queryName = `KonvexInvestment ibkr-steuer - v${queryRevision}`;
    const logPrefix = '[ibkr-steuer 0.3.10]';
    const log = (...args) => console.info(logPrefix, ...args);
    const activityListSelector = 'am-item-manipulator[manipulator-id="ACTIVITY_FLEX"] flex-queries-data';
    const queryRowSelector = '[ng-repeat^="flexQuery in "]';
    const sectionLink = 'a[ng-click*="openFlexFieldModal"][aria-label]';
    const detailOption = 'a[ng-click*="addRemoveSetting"][aria-label]';
    const action = 'button, a, input[type="submit"], [role="button"]';
    const sections = [
        { names: ['Account Information', 'Kontoinformationen'], fields: [
            ['Account ID', 'Konto-ID', 'Kontonummer'], ['Currency', 'Währung'],
        ] },
        { names: ['Corporate Actions', 'Kapitalmaßnahmen'], options: [['Detail']] },
        { names: ['Financial Instrument Information', 'Informationen zum Finanzinstrument'] },
        { names: ['Forex P/L Details', 'Forex-G&V-Details'], options: [['Transaction', 'Transaktion']] },
        { names: [
            'Realized and Unrealized Performance Summary in Base',
            'Realisierte und unrealisierte Performance-Zusammenfassung in der Basiswährung',
        ] },
        { names: ['Statement of Funds', 'Kapitalflussrechnung', 'Kapitalflussrechnung (Statement of Funds)'], options: [
            ['Base Currency Summary', 'Basiswährungsübersicht'],
            ['Currency Breakout', 'Currency Breakdown', 'Währungsaufschlüsselung'],
        ], startingBalances: true },
        { names: ['Trades'], options: [['Execution', 'Executions', 'Ausführung'], ['Closed Lots', 'Geschlossene Lots']] },
        { names: ['Transfers', 'Depotüberträge', 'Überträge'], options: [
            ['Transfer', 'Übertrag'], ['Lot', 'Los'],
        ], fields: [
            ['Account ID', 'Konto-ID', 'Kontonummer'], ['Currency', 'Währung'], ['Asset Class', 'Anlageklasse'],
            ['Symbol'], ['Conid'], ['ISIN'], ['Report Date', 'Berichtsdatum'], ['Date', 'Datum'],
            ['Date/Time', 'Datum/Uhrzeit'], ['Type', 'Typ'], ['Direction', 'Richtung'], ['Quantity', 'Menge'],
            ['Cost Basis', 'Kostenbasis'], ['Open Date Time', 'Eröffnungsdatum und -uhrzeit'],
            ['Transaction ID', 'Transaktions-ID'], ['Level of Detail', 'Detailebene'],
            ['Position Instruction ID'], ['Position InstructionSet ID'],
        ] },
    ];

    const normalize = value => String(value ?? '').replace(/\s+/g, ' ').trim().toLowerCase();
    const matches = (value, names) => names.some(name => normalize(value) === normalize(name));
    const visible = element => element?.getClientRects().length > 0
        && getComputedStyle(element).visibility === 'visible';
    const ready = element => visible(element)
        && !element.matches(':disabled, .disabled, [aria-disabled="true"]');

    function find(scope, selector, description, predicate = () => true) {
        const found = [...scope.querySelectorAll(selector)].filter(element => visible(element) && predicate(element));
        if (found.length > 1) throw new Error(`More than one ${description} is visible.`);
        return found[0];
    }

    function labelled(scope, selector, names) {
        return find(scope, selector, names[0], element => [
            element.getAttribute('aria-label'), element.getAttribute('title'),
            element.getAttribute('data-original-title'), element.textContent,
        ].some(value => matches(value, names)));
    }

    async function waitFor(get, description, timeout = 10000) {
        const deadline = performance.now() + timeout;
        do {
            const result = get();
            if (result) return result;
            await new Promise(resolve => setTimeout(resolve, 80));
        } while (performance.now() < deadline);
        throw new Error(`Could not verify ${description}.`);
    }

    function inViewport(element) {
        const { top, bottom, left, right } = element.getBoundingClientRect();
        return top >= 0 && left >= 0 && right <= window.innerWidth && bottom <= window.innerHeight;
    }

    async function click(get, description, { reveal = false } = {}) {
        const getReady = () => {
            const candidate = get();
            return ready(candidate) && candidate;
        };
        let element = await waitFor(getReady, description);
        if (reveal) {
            if (!inViewport(element)) {
                log(`Scrolling to ${description}.`);
                element.scrollIntoView({ block: 'center', inline: 'nearest', behavior: 'instant' });
            }
            element = await waitFor(() => {
                const candidate = getReady();
                return candidate && inViewport(candidate) && candidate;
            }, `${description} in the viewport`);
            element.focus({ preventScroll: true });
        }
        log(`Clicking ${description}.`);
        element.click();
    }

    function modal() {
        const shell = document.getElementById('amModal');
        if (shell && (!visible(shell) || shell.getAttribute('aria-hidden') === 'true')) return null;
        return find(shell || document, '#amModalContent', 'IBKR dialog');
    }

    function modalSettled() {
        const shell = document.getElementById('amModal');
        const panel = shell?.querySelector('#amModalDialog');
        return shell?.classList.contains('show') && panel
            && ![...shell.getAnimations(), ...panel.getAnimations()]
                .some(animation => animation.pending || animation.playState === 'running');
    }

    async function submitModal(getButton, label) {
        // Bootstrap can ignore hide() while the dialog is still transitioning in.
        await waitFor(modalSettled, `IBKR to finish opening the dialog for ${label}`);
        await click(getButton, label, { reveal: true });
        // IBKR reuses the modal shell. Wait for Bootstrap to finish removing its backdrop.
        const closed = () => !modal() && !document.querySelector('.modal-backdrop');
        try {
            await waitFor(closed, `${label} to close the dialog`, 1500);
        } catch {
            if (!ready(getButton())) {
                await waitFor(closed, `${label} to close the dialog`, 60000);
                return;
            }
            const hint = document.createElement('div');
            hint.setAttribute('role', 'status');
            hint.style.cssText = 'position:fixed;top:1rem;left:1rem;z-index:2147483647;'
                + 'padding:.75rem 1rem;background:#17365d;color:white;border-radius:.35rem;'
                + 'pointer-events:none;max-width:calc(100vw - 2rem)';
            hint.textContent = `ibkr-steuer is waiting for ${label}. Click the IBKR button to continue.`;
            console.warn(logPrefix, hint.textContent);
            document.body.append(hint);
            try {
                await waitFor(closed, `${label} to close the dialog`, 60000);
            } finally {
                hint.remove();
            }
        }
    }

    function setInput(input, value) {
        Object.getOwnPropertyDescriptor(HTMLInputElement.prototype, 'value').set.call(input, value);
        input.dispatchEvent(new Event('input', { bubbles: true }));
        input.dispatchEvent(new Event('change', { bubbles: true }));
    }

    function choose(select, choices) {
        if (!ready(select) || select.multiple) throw new Error('The expected dropdown is unavailable.');
        const option = [...select.options].find(item => !item.disabled && choices(item));
        if (!option) throw new Error('The expected dropdown option is unavailable.');
        if (select.value !== option.value) {
            select.value = option.value;
            select.dispatchEvent(new Event('change', { bubbles: true }));
        }
        if (select.value !== option.value) throw new Error('IBKR did not accept the dropdown selection.');
    }

    const optionValue = option => option.value.replace(/^string:/, '');
    const hasOption = (select, value) => ready(select)
        && [...select.options].some(option => !option.disabled && optionValue(option) === value);

    function isChecked(input) {
        return input.checked || input.parentElement.classList.contains('checked');
    }

    async function setCheckbox(input, selected) {
        if (isChecked(input) !== selected) {
            // IBKR's iCheck wrapper uses the helper to update its Angular model.
            const helper = input.parentElement.querySelector('.iCheck-helper');
            await click(() => input.disabled ? null : helper || input, 'field checkbox');
            await waitFor(() => isChecked(input) === selected, 'field selection');
        }
    }

    async function configureSection(form, section) {
        const sectionName = section.names[0];
        const open = () => labelled(form, sectionLink, section.names);
        await click(open, sectionName);
        const dialog = await waitFor(() => {
            const current = modal();
            return current && matches(current.querySelector('#amModalTitle')?.textContent, section.names) && current;
        }, `${sectionName} field editor`);
        log(`Waiting for ${sectionName} fields.`);
        const fieldSelector = 'tbody input[type="checkbox"][aria-label]';
        const table = await waitFor(() => {
            const current = dialog.querySelector('flex-fields-table');
            return current?.querySelector('thead input[type="checkbox"]') && current.querySelector(fieldSelector)
                && current;
        }, `${sectionName} field list`);
        log(`Loaded ${sectionName} fields.`, { availableFields: table.querySelectorAll(fieldSelector).length });

        const wanted = [...(section.options || [])];
        const balanceOption = ['Include Starting and Ending Balances', 'Anfangs- und Endsaldo miteinbeziehen'];
        if (section.startingBalances && labelled(dialog, detailOption, balanceOption)) wanted.push(balanceOption);
        for (const names of wanted) {
            if (!labelled(dialog, detailOption, names)) throw new Error(`Missing option ${names[0]}.`);
        }
        for (const option of dialog.querySelectorAll(detailOption)) {
            const names = [option.getAttribute('aria-label')];
            const selected = wanted.some(choices => matches(names[0], choices));
            const getOption = () => labelled(dialog, detailOption, names);
            if (option.classList.contains('active') !== selected) {
                await click(getOption, names[0]);
                await waitFor(() => getOption()?.classList.contains('active') === selected, names[0]);
            }
        }

        const fields = [...table.querySelectorAll(fieldSelector)];
        if (section.fields) {
            const labels = fields.map(field => normalize(field.getAttribute('aria-label').split(' - ')[0]));
            const needed = section.fields.map(names => {
                const index = labels.findIndex(label => matches(label, names));
                if (index < 0) throw new Error(`Missing ${sectionName} field ${names[0]}.`);
                return index;
            });
            for (const [index, field] of fields.entries()) await setCheckbox(field, needed.includes(index));
        } else if (fields.some(field => !isChecked(field))) {
            const selectAll = find(table, 'thead input[type="checkbox"]', 'Select All checkbox');
            if (!selectAll) throw new Error('IBKR did not show Select All.');
            await setCheckbox(selectAll, true);
            await waitFor(() => fields.every(isChecked), 'all section fields');
        }

        log(`Prepared ${sectionName}.`, {
            selectedOptions: wanted.map(names => names[0]),
            selectedFields: fields.filter(isChecked).length,
            availableFields: fields.length,
        });
        const saveButton = '#amModalFooter #amModal_save';
        try {
            await submitModal(() => find(dialog, saveButton, 'Save button'), `Save for ${sectionName}`);
            await waitFor(() => open()?.classList.contains('active'), `that ${sectionName} is marked selected`);
        } catch (error) {
            const button = dialog.querySelector(saveButton);
            console.warn(logPrefix, `${sectionName} could not be saved.`, {
                dialogOpen: Boolean(modal()),
                saveFound: Boolean(button),
                saveEnabled: ready(button),
                saveInViewport: Boolean(visible(button) && inViewport(button)),
            });
            throw error;
        }
        log(`Saved ${sectionName}.`);
    }

    function createForm() {
        return find(document, 'flex-query', 'new Activity Flex Query form', form =>
            [...form.querySelectorAll('h4')].some(heading => matches(heading.textContent, [
                'Create Activity Flex Query', 'Create an Activity Flex Query',
                'Kontoumsatz-Flex-Query erstellen', 'Kontoumsatz-Flex-Query anlegen',
            ])) && form.querySelector(sectionLink));
    }

    function hasSymbolFilters(scope) {
        const filters = scope.querySelector('flex-filters .btn-filters');
        return filters && [...filters.children].some(child => !child.matches('a[ng-click*="openAssetSearchModal"]'));
    }

    async function createQuery(form) {
        const account = find(form, 'am-form-label[ng-if*="!$ctrl.template.isMultiAccount"]', 'selected account');
        if (!/^[A-Z]{1,3}\d{4,}$/.test(account?.getAttribute('value-text') || '')) {
            throw new Error('Open the Activity Flex Query form with a single account selected.');
        }
        const name = find(form, '#queryName', 'query name');
        if (!ready(name)) throw new Error('The query name field is unavailable.');
        if (name.value && name.value !== queryName) {
            throw new Error(`Open a new query or set its name to ${queryName}.`);
        }
        if (hasSymbolFilters(form)) {
            throw new Error('Open a query without symbol filters for a full account export.');
        }
        setInput(name, queryName);
        if (name.value !== queryName || name.matches('.ng-invalid') || !name.validity.valid) {
            throw new Error(`IBKR did not accept the query name ${queryName}.`);
        }
        log('Configuring the Activity Flex Query.');
        for (const section of sections) await configureSection(form, section);

        log('Setting XML format, date format, and daily exchange rates.');
        choose(form.querySelector('#outputFormat'), option => option.label === 'XML');
        choose(form.querySelector('#outDateFormat'), option => option.label === 'yyyy-MM-dd');
        choose(form.querySelector('select[ng-model="$ctrl.formData.outTimeFormat"]'), option => option.value === 'HH:mm:ss');
        choose(form.querySelector('#outDateTimeSeparator'), option => optionValue(option) === 'space');
        choose(form.querySelector('#rpnlType'), option => option.value.replace(/^string:/, '') === 'Default');
        for (const id of [
            'includeConversionRates_on', 'includeCanceledTrades_off', 'includeAuditTrailFields_off',
            'displayAcctAlias_off', 'isByDay_off',
        ]) {
            const get = () => find(form, `#${id}`, id);
            if (get()?.getAttribute('aria-checked') !== 'true') await click(get, id);
            await waitFor(() => get()?.getAttribute('aria-checked') === 'true', id);
        }
        await click(() => labelled(document, action, ['Continue', 'Weiter']), 'Flex Query Continue button');
        await waitFor(() => labelled(document, 'h1, h2, h3, h4', [
            'Review Your Activity Flex Query', 'Kontoumsatz-Flex-Query überprüfen', 'Kontoumsatz-Flex-Query prüfen',
            'Überprüfen Sie Ihre Kontoumsatz-Flex-Query',
        ]), 'Activity Flex Query review');
        await click(() => labelled(document, action, ['Create', 'Erstellen']), 'Flex Query Create button');
    }

    const activityList = () => find(document, activityListSelector, 'Activity Flex Query list');
    const savedQuery = list => find(list, queryRowSelector, queryName,
        row => matches(row.querySelector('strong')?.textContent, [queryName]));
    const downloading = list => visible(list.querySelector('loading-overlay[ng-show*="isDownloading"]'));
    const queryRows = list => [...list.querySelectorAll(queryRowSelector)].filter(visible);
    const loadingQueryList = list => visible(list.querySelector('loading-overlay[ng-if*="loadInProgress"]'));
    const readyActivityList = () => {
        const list = activityList();
        return list && !loadingQueryList(list)
            && (queryRows(list).length || visible(list.querySelector('.alert-no-results'))) && list;
    };
    const creationConfirmation = () => find(document, '[ng-if="ctrl.isSuccess"]', 'Flex Query confirmation',
        panel => matches(panel.querySelector('[translate="flexQueries.info.cutomFlexQueryCreatedSuccessMsg"] strong')
            ?.textContent, [queryName]));

    async function lookupQuery(list) {
        const row = savedQuery(list);
        const search = find(list, 'input[name="queryName"]', 'Flex Query search');
        if (row || !search) return row;
        const clear = list.querySelector('span[ng-click*="clearFilters"]');
        const paginated = [...list.querySelectorAll('pagination-controls a, pagination-controls button')].some(visible);
        if (!search.value && !ready(clear) && !paginated) {
            return null;
        }

        log(`Searching saved queries for ${queryName}.`);
        const before = queryRows(list);
        setInput(search, queryName);
        await click(() => find(list, 'span[ng-click*="updateFilters"]', 'query search button'), 'query search button');
        let allFilteredSince;
        const result = await waitFor(() => {
            if (downloading(list)) return null;
            const exact = savedQuery(list);
            if (exact) return { row: exact };
            const rows = queryRows(list);
            const updated = rows.length !== before.length || rows.some((item, index) => item !== before[index]);
            const filtered = updated && ready(list.querySelector('span[ng-click*="clearFilters"]')) && rows.every(item =>
                normalize(item.querySelector('strong')?.textContent).includes(normalize(queryName)));
            if (!filtered) {
                allFilteredSince = undefined;
                return null;
            }
            allFilteredSince ??= performance.now();
            return performance.now() - allFilteredSince >= 400 && { row: null };
        }, 'saved query search results');
        return result.row;
    }

    async function finishQueryCreation() {
        const result = await waitFor(() => {
            const confirmation = creationConfirmation();
            if (confirmation) return { confirmation };
            const dialog = modal();
            if (dialog && labelled(dialog, '#amModalFooter a, #amModalFooter button', ['OK'])) return { dialog };
            const list = activityList();
            const row = list && savedQuery(list);
            return row && { row };
        }, `created query ${queryName}`);
        if (result.confirmation) {
            await click(() => find(result.confirmation, 'a[ng-click*="navigateToFlexQueries()"]', 'confirmation button'),
                'IBKR creation acknowledgement');
        } else if (result.dialog) {
            await submitModal(() => labelled(result.dialog, '#amModalFooter a, #amModalFooter button', ['OK']),
                'IBKR creation acknowledgement');
        }
        if (!result.row) {
            await waitFor(() => {
                const list = activityList();
                return list && savedQuery(list);
            }, `saved query ${queryName}`);
        }
        log(`IBKR saved ${queryName}.`);
    }

    async function ensureQuery() {
        if (!creationConfirmation()) {
            let form = createForm();
            if (!form) {
                const list = await waitFor(readyActivityList, 'IBKR to finish loading the Activity Flex Query list');
                if (await lookupQuery(list)) {
                    log(`Using saved query ${queryName}.`);
                    return;
                }
                log(`Creating query ${queryName}.`);
                await click(() => find(list, '.panel-heading a[ng-click*="navigateToCreateEdit()"]', 'Create query button'),
                    'Activity Flex Query Create button');
                form = await waitFor(createForm, 'new Activity Flex Query form');
            }
            await createQuery(form);
        }
        await finishQueryCreation();
    }

    function runDialog() {
        const dialog = modal();
        return matches(dialog?.querySelector('#amModalTitle')?.textContent, [queryName])
            && dialog.querySelector('[ng-form="ctrl.runOptionsForm"]')
            && dialog.querySelector('#amModal_period')
            && dialog.querySelector('#amModal_run')
            && dialog;
    }

    const loadingRunOptions = dialog => visible(dialog.querySelector('loading-overlay[ng-show="ctrl.isLoading"]'));

    class UnavailableYear extends Error {}

    function calendarFor(input) {
        // IBKR appends each calendar to the page and can leave both visible.
        const page = typeof unsafeWindow === 'undefined' ? window : unsafeWindow;
        return page.jQuery?.(input).data('datepicker');
    }

    function calendarView(input) {
        const view = calendarFor(input)?.picker?.[0]?.querySelector('.datepicker-days');
        return visible(view) ? view : null;
    }

    const dayCells = '.day[data-date]:not(.old):not(.new)';
    const monthIndex = date => date.getUTCFullYear() * 12 + date.getUTCMonth();
    const pickerMonth = view => monthIndex(new Date(Number(view.querySelector(dayCells)?.dataset.date ?? NaN)));
    const validDate = input => input.value && input.validity.valid && !input.matches('.ng-invalid');
    const selectableDays = view => [...view.querySelectorAll(dayCells)].filter(cell =>
        ready(cell) && !cell.classList.contains('disabled-date'));

    async function openCalendar(input, description) {
        const calendar = await waitFor(() => calendarFor(input), `${description} to initialize`);
        await click(() => input, description, { reveal: true });
        if (!visible(calendar.picker[0])) calendar.show();
        return waitFor(() => calendarView(input), description);
    }

    async function closeCalendar(input) {
        const calendar = calendarFor(input);
        if (!visible(calendar?.picker?.[0])) return;
        calendar.hide();
        await waitFor(() => !visible(calendar.picker[0]), `IBKR to close the ${input.id} calendar`);
    }

    async function moveCalendar(input, view, direction) {
        const previous = pickerMonth(view);
        const selector = direction < 0 ? '.prev' : '.next';
        const button = view.querySelector(selector);
        if (!ready(button)) return false;
        button.click();
        return waitFor(() => {
            const current = calendarView(input);
            return current && pickerMonth(current) === previous + direction && current;
        }, `the next month in the ${input.id} calendar`);
    }

    async function selectCalendarDate(input, year, from) {
        const direction = from ? 1 : -1;
        const target = year * 12 + (from ? 0 : 11);
        const prior = input.value;
        let view = await openCalendar(input, from ? 'From Date picker' : 'To Date picker');
        while (pickerMonth(view) !== target) {
            const month = pickerMonth(view);
            if (!Number.isFinite(month)) {
                throw new Error('Could not identify the month displayed in the IBKR calendar.');
            }
            const nextView = await moveCalendar(input, view, Math.sign(target - month));
            if (!nextView) {
                if (Math.floor(month / 12) === year) break;
                throw new UnavailableYear(`No selectable date for ${year}.`);
            }
            view = nextView;
        }

        while (Math.floor(pickerMonth(view) / 12) === year) {
            const cells = selectableDays(view);
            const day = from ? cells[0] : cells.at(-1);
            if (day) {
                const date = new Date(Number(day.dataset.date)).toISOString().slice(0, 10);
                const active = day.classList.contains('active');
                await click(() => day, date);
                await waitFor(() => validDate(input) && (input.value !== prior || active),
                    `IBKR to accept ${date}`);
                await closeCalendar(input);
                return { date, value: input.value };
            }
            const nextView = await moveCalendar(input, view, direction);
            if (!nextView) break;
            view = nextView;
        }
        throw new UnavailableYear(`No selectable date for ${year}.`);
    }

    async function openRunDialog(periodName) {
        if (!runDialog()) {
            if (modal()) throw new Error(`Open the Run dialog for ${queryName}.`);
            const list = await waitFor(activityList, 'Activity Flex Query list');
            await click(() => {
                const row = savedQuery(list);
                return row && find(row, 'a[ng-click*="openOptionsModal(flexQuery)"]', 'Run arrow');
            }, `Run arrow for ${queryName}`);
        }
        const dialog = await waitFor(() => {
            const current = runDialog();
            return current && modalSettled() && !loadingRunOptions(current)
                && hasOption(current.querySelector('#amModal_period'), periodName)
                && hasOption(current.querySelector('#amModal_outputFormat'), 'XML') && current;
        }, `IBKR Run options for ${periodName} and XML`);
        if (find(dialog, 'select[name*="multiAccount" i]', 'multi-account format')) {
            throw new Error('Select one account in Client Portal before running the export.');
        }
        if (hasSymbolFilters(dialog)) throw new Error('Clear the IBKR symbol filters for a full account export.');
        return dialog;
    }

    async function customDateFields(dialog) {
        choose(dialog.querySelector('#amModal_period'), option => optionValue(option) === 'Custom');
        const from = await waitFor(() => find(dialog, '#fromDate', 'From Date input'), 'From Date input');
        const to = await waitFor(() => find(dialog, '#toDate', 'To Date input'), 'To Date input');
        await closeCalendar(from);
        await closeCalendar(to);
        return { from, to };
    }

    async function cancelRunDialog(dialog, label) {
        await submitModal(() => find(dialog, '#amModal_cancel', 'Cancel button'), label);
    }

    async function discoverYears(today) {
        log('Checking the dates available in the IBKR calendar.');
        const dialog = await openRunDialog('Custom');
        const { from } = await customDateFields(dialog);
        let view = await openCalendar(from, 'From Date picker');
        const deadline = performance.now() + 15000;
        const checkMonth = () => {
            const month = pickerMonth(view);
            if (!Number.isFinite(month) || performance.now() > deadline) {
                throw new Error('Could not determine the available years from the IBKR calendar.');
            }
            return month;
        };
        const latestMonth = today.getFullYear() * 12 + today.getMonth();
        while (checkMonth() < latestMonth) {
            const nextView = await moveCalendar(from, view, 1);
            if (!nextView) break;
            view = nextView;
        }

        const years = new Set();
        const emptyMonths = new Set();
        do {
            const month = checkMonth();
            const year = Math.floor(month / 12);
            if (selectableDays(view).length && month <= latestMonth) years.add(year);
            else emptyMonths.add(month);
            // Some calendars gray out older months while leaving the arrow enabled.
            if (years.size && month % 12 === 0 && !years.has(year)
                && Array.from({ length: 12 }, (_, index) => month + index).every(index => emptyMonths.has(index))) break;
            const nextView = await moveCalendar(from, view, -1);
            if (!nextView) break;
            view = nextView;
        } while (true);

        await closeCalendar(from);
        await cancelRunDialog(dialog, 'Close calendar discovery');
        const available = [...years].sort((a, b) => a - b);
        log('Years with selectable dates.', available);
        return available;
    }

    async function runQuery(year, currentYear) {
        const periodName = year === currentYear ? 'YearToDate' : 'Custom';
        const dialog = await openRunDialog(periodName);
        const format = dialog.querySelector('#amModal_outputFormat');
        const period = dialog.querySelector('#amModal_period');
        choose(format, option => optionValue(option) === 'XML');
        if (year === currentYear) {
            choose(period, option => optionValue(option) === periodName);
        } else {
            const { from, to } = await customDateFields(dialog);
            const start = await selectCalendarDate(from, year, true);
            const end = await selectCalendarDate(to, year, false);
            if (from.value !== start.value || to.value !== end.value || end.date < start.date
                || !validDate(from) || !validDate(to)) {
                throw new Error(`IBKR changed the date range for ${year}.`);
            }
            log(`Using ${start.date} through ${end.date} for ${year}.`);
        }

        let filename;
        const nameDownload = event => {
            // IBKR clicks a temporary download link after generating the XML.
            const link = event.target.closest?.('a[download]');
            if (link?.protocol !== 'blob:' || !/\.xml$/i.test(link.download)) return;
            const stem = link.download.slice(0, -4);
            if (!matches(stem.replaceAll('_', ' '), [queryName])) return;
            const yearSuffix = periodName === 'YearToDate' ? `${year}-YTD` : year;
            filename = `${stem}-${yearSuffix}.xml`;
            link.download = filename;
        };
        document.addEventListener('click', nameDownload, true);
        try {
            await submitModal(() => {
                if (optionValue(format) !== 'XML' || optionValue(period) !== periodName || loadingRunOptions(dialog)) return null;
                return find(dialog, '#amModal_run', 'Run button');
            }, `Run for ${year}`);
            await waitFor(() => {
                const list = activityList();
                return filename && list && !downloading(list);
            }, `the ${year} XML download`, 60000);
            log(`IBKR started the download for ${filename}.`);
        } finally {
            document.removeEventListener('click', nameDownload, true);
        }
    }

    function chooseYears(availableYears) {
        const dialog = document.createElement('dialog');
        dialog.style.cssText = 'max-width:22rem;padding:1.25rem;border:1px solid #888;border-radius:.5rem';
        dialog.setAttribute('aria-label', 'Export IBKR XML');
        dialog.innerHTML = `
            <form method="dialog">
                <h3>Export IBKR XML</h3>
                <label>Years
                    <select name="mode">
                        <option value="all">All years</option>
                        <option value="current">Current year to date</option>
                        <option value="custom">Custom years</option>
                    </select>
                </label>
                <fieldset hidden>
                    <legend>Select years</legend>
                    ${(availableYears || []).map(year => `<label style="display:block"><input type="checkbox" name="year" value="${year}"> ${year}</label>`).join('')}
                </fieldset>
                <p role="status"></p>
                <button value="cancel">Cancel</button>
                <button value="export">Export</button>
            </form>`;
        const mode = dialog.querySelector('select');
        const fieldset = dialog.querySelector('fieldset');
        const status = dialog.querySelector('[role="status"]');
        if (availableYears) {
            mode.value = 'custom';
            fieldset.hidden = false;
            if (!availableYears.length) status.textContent = 'IBKR has no selectable years.';
        }
        mode.addEventListener('change', () => {
            if (mode.value === 'custom' && !availableYears) {
                dialog.close('discover');
                return;
            }
            fieldset.hidden = mode.value !== 'custom';
            status.textContent = '';
        });
        const checkedYears = () => [...fieldset.querySelectorAll('input:checked')].map(input => Number(input.value));
        dialog.addEventListener('submit', event => {
            if (event.submitter?.value === 'export' && mode.value === 'custom' && !checkedYears().length) {
                event.preventDefault();
                status.textContent = 'Select at least one year.';
            }
        });
        return new Promise(resolve => {
            dialog.addEventListener('close', () => {
                let result = null;
                if (dialog.returnValue === 'discover') result = { mode: 'discover' };
                if (dialog.returnValue === 'export') result = { mode: mode.value, years: checkedYears() };
                dialog.remove();
                resolve(result);
            }, { once: true });
            document.body.append(dialog);
            dialog.showModal();
        });
    }

    async function exportReports() {
        const activeRun = runDialog();
        if (modal() && !activeRun) throw new Error('Close the open IBKR dialog and try again.');
        if (!activeRun) await ensureQuery();
        const today = new Date();
        const currentYear = today.getFullYear();
        let selection = await chooseYears();
        let availableYears;
        if (selection?.mode === 'discover') {
            availableYears = await discoverYears(today);
            selection = await chooseYears(availableYears);
        }
        if (!selection) return;
        let years = selection.years;
        if (selection.mode === 'current') years = [currentYear];
        if (selection.mode === 'all') years = availableYears ?? await discoverYears(today);

        const requested = [];
        const skipped = [];
        for (const year of years) {
            try {
                await runQuery(year, currentYear);
                requested.push(year);
            } catch (error) {
                if (!(error instanceof UnavailableYear) || selection.mode !== 'all') throw error;
                skipped.push(year);
                log(error.message);
                const dialog = runDialog();
                if (!dialog) throw error;
                await cancelRunDialog(dialog, `Cancel for ${year}`);
            }
        }
        const summary = requested.length ? `XML requested for ${requested.join(', ')}.` : 'No XML requests were sent.';
        const skippedMessage = skipped.length ? ` No selectable dates for ${skipped.join(', ')}.` : '';
        log(summary + skippedMessage);
        if (skipped.length) window.alert(`ibkr-steuer: ${summary}${skippedMessage}`);
    }

    const flexQueriesPath = '/AccountManagement/AmAuthentication?action=FlexQueries';
    const autostartKey = 'ibkr-steuer-autostart';
    const isFlexQueriesUrl = () => location.pathname.startsWith('/AccountManagement/')
        && new URLSearchParams(location.search).get('action') === 'FlexQueries';
    const canExportHere = () => runDialog() || creationConfirmation() || createForm() || activityList();

    // IBKR keeps the Flex Queries URL when the user moves on to another tab or edits a query.
    function flexQueriesLoading() {
        const tab = document.getElementById('tab-FlexQueries');
        const activeTab = visible(tab) && tab.closest('.nav')?.querySelector('.nav-link.active');
        return activeTab ? activeTab === tab : isFlexQueriesUrl() && performance.now() < 10000;
    }

    async function startExport() {
        sessionStorage.removeItem(autostartKey);
        await waitFor(() => canExportHere() || !flexQueriesLoading(), 'the Flex Queries page').catch(() => null);
        if (canExportHere()) {
            await exportReports();
            return;
        }
        log('Opening Flex Queries in a new tab.');
        GM_setValue(autostartKey, Date.now() + 2 * 60000);
        GM_openInTab(location.origin + flexQueriesPath, { active: true, insert: true, setParent: true });
    }

    // The opened tab moves the request to its sessionStorage, which survives a login in that tab.
    function claimAutostart() {
        const offeredUntil = GM_getValue(autostartKey);
        if (!offeredUntil || !(isFlexQueriesUrl() || location.pathname.startsWith('/sso/'))) return;
        GM_deleteValue(autostartKey);
        if (Date.now() < offeredUntil) {
            sessionStorage.setItem(autostartKey, JSON.stringify({ until: Date.now() + 30 * 60000 }));
        }
    }

    async function resumeExport() {
        claimAutostart();
        let request;
        while ((request = JSON.parse(sessionStorage.getItem(autostartKey)))) {
            if (Date.now() > request.until) {
                sessionStorage.removeItem(autostartKey);
                log('The automatic start expired.');
            } else if (readyActivityList()) {
                await onCommand('annual XML export', startExport);
                return;
            } else if (location.pathname.startsWith('/portal') && !request.redirected) {
                // After a login, IBKR opens the portal home page instead of the requested page.
                sessionStorage.setItem(autostartKey, JSON.stringify({ ...request, redirected: true }));
                log('Returning to Flex Queries after login.');
                location.assign(flexQueriesPath);
                return;
            }
            await new Promise(resolve => setTimeout(resolve, 100));
        }
    }

    let running = false;
    async function onCommand(description, task) {
        if (running) {
            log('A command is already running.');
            return;
        }
        running = true;
        log(`Starting ${description}.`);
        try {
            await task();
        } catch (error) {
            console.error(logPrefix, error.message);
            window.alert(`ibkr-steuer: ${error.message}`);
        } finally {
            running = false;
        }
    }

    log('Userscript loaded.');
    GM_registerMenuCommand('Export ibkr-steuer XML…', () => onCommand('annual XML export', startExport));
    resumeExport().catch(error => console.error(logPrefix, error.message));
})();
