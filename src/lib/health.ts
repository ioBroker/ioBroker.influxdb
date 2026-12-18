/**
 * What influxdb reports to the system health of admin (message `getHealth`, `common.supportedMessages.health`): what
 * only the adapter knows. A finding is a condition, not an event: it is reported as long as it is true, and admin
 * drops it when it is no longer reported. That InfluxDB is not connected admin sees itself in `info.connection`.
 */

type Languages = 'en' | 'de' | 'ru' | 'pt' | 'nl' | 'fr' | 'it' | 'es' | 'pl' | 'uk' | 'zh-cn';
type Texts = Record<Languages, string>;

/** One finding, as admin wants it */
export interface HealthFinding {
    check: string;
    severity: 'error' | 'warning' | 'info';
    lens?: 'running' | 'config' | 'devices' | 'security' | 'recovery' | 'tidy';
    subject?: string;
    title: Texts;
    message: Texts;
    link?: string;
}

/** What is wrong with the login: the stored secret cannot be decrypted, or InfluxDB rejects it (HTTP 401) */
export interface LoginProblem {
    problem: 'unreadable' | 'rejected';
    /** The answer of InfluxDB, for `rejected` */
    error?: string;
}

/** What the adapter knows, see {@link healthFindings} */
export interface HealthInput {
    /** `1.x` logs in with user and password, `2.x` and `3.x` with a token */
    dbversion: string;
    /** The database (1.x, 3.x) or bucket (2.x) */
    dbname: string;
    /** The login does not work; `null` if it does or is not known yet */
    login: LoginProblem | null;
    /** Why the retention of the settings could not be set; `null` if it was set */
    retentionError: string | null;
    /** Values wait in the buffer, because writing fails; `null` if writing works */
    buffer: {
        /** The values in the buffer */
        count: number;
        /** Since when writing fails, in ms */
        since: number;
        /** The last error */
        error: string;
    } | null;
    /** The datapoints whose values InfluxDB refused because of the type of the field, and why */
    typeConflicts: { id: string; error: string; ts: number }[];
}

/** Writing has to fail for so long before the buffer is reported: a short outage or a slow moment is normal */
export const BUFFER_GRACE = 5 * 60_000;

/** Admin takes at most so many findings of an instance */
const MAX_FINDINGS = 20;

/** Errors are cut to this length, admin takes at most 500 characters per message */
const MAX_ERROR = 200;

const LANGUAGES: Languages[] = ['en', 'de', 'ru', 'pt', 'nl', 'fr', 'it', 'es', 'pl', 'uk', 'zh-cn'];

const TEXTS: Record<string, Texts> = {
    loginTitle: {
        en: 'Logins that InfluxDB does not accept',
        de: 'Anmeldungen, die InfluxDB nicht akzeptiert',
        ru: 'Учётные данные, которые InfluxDB не принимает',
        pt: 'Credenciais que o InfluxDB não aceita',
        nl: 'Aanmeldgegevens die InfluxDB niet accepteert',
        fr: "Identifiants qu'InfluxDB n'accepte pas",
        it: 'Credenziali che InfluxDB non accetta',
        es: 'Credenciales que InfluxDB no acepta',
        pl: 'Dane logowania, których InfluxDB nie akceptuje',
        uk: 'Облікові дані, які InfluxDB не приймає',
        'zh-cn': 'InfluxDB 不接受的登录信息',
    },
    tokenUnreadable: {
        en: 'The stored token cannot be read, probably it was encrypted on another system. Enter the token again in the instance settings.',
        de: 'Das gespeicherte Token kann nicht gelesen werden, wahrscheinlich wurde es auf einem anderen System verschlüsselt. Geben Sie das Token in den Instanzeinstellungen erneut ein.',
        ru: 'Сохранённый токен не удаётся прочитать, вероятно, он был зашифрован на другой системе. Введите токен заново в настройках экземпляра.',
        pt: 'O token guardado não pode ser lido, provavelmente foi encriptado noutro sistema. Introduza o token novamente nas definições da instância.',
        nl: 'Het opgeslagen token kan niet worden gelezen, waarschijnlijk is het op een ander systeem versleuteld. Voer het token opnieuw in bij de instellingen van de instantie.',
        fr: "Le jeton enregistré ne peut pas être lu, il a probablement été chiffré sur un autre système. Saisissez à nouveau le jeton dans les paramètres de l'instance.",
        it: "Il token salvato non può essere letto, probabilmente è stato cifrato su un altro sistema. Inserite di nuovo il token nelle impostazioni dell'istanza.",
        es: 'El token guardado no se puede leer, probablemente se cifró en otro sistema. Vuelva a introducir el token en la configuración de la instancia.',
        pl: 'Nie można odczytać zapisanego tokenu, prawdopodobnie został zaszyfrowany w innym systemie. Wprowadź token ponownie w ustawieniach instancji.',
        uk: 'Збережений токен не вдається прочитати, ймовірно, його зашифровано на іншій системі. Введіть токен знову в налаштуваннях екземпляра.',
        'zh-cn': '无法读取已保存的令牌，可能是在另一个系统上加密的。请在实例设置中重新输入令牌。',
    },
    passwordUnreadable: {
        en: 'The stored password cannot be read, probably it was encrypted on another system. Enter the password again in the instance settings.',
        de: 'Das gespeicherte Passwort kann nicht gelesen werden, wahrscheinlich wurde es auf einem anderen System verschlüsselt. Geben Sie das Passwort in den Instanzeinstellungen erneut ein.',
        ru: 'Сохранённый пароль не удаётся прочитать, вероятно, он был зашифрован на другой системе. Введите пароль заново в настройках экземпляра.',
        pt: 'A palavra-passe guardada não pode ser lida, provavelmente foi encriptada noutro sistema. Introduza a palavra-passe novamente nas definições da instância.',
        nl: 'Het opgeslagen wachtwoord kan niet worden gelezen, waarschijnlijk is het op een ander systeem versleuteld. Voer het wachtwoord opnieuw in bij de instellingen van de instantie.',
        fr: "Le mot de passe enregistré ne peut pas être lu, il a probablement été chiffré sur un autre système. Saisissez à nouveau le mot de passe dans les paramètres de l'instance.",
        it: "La password salvata non può essere letta, probabilmente è stata cifrata su un altro sistema. Inserite di nuovo la password nelle impostazioni dell'istanza.",
        es: 'La contraseña guardada no se puede leer, probablemente se cifró en otro sistema. Vuelva a introducir la contraseña en la configuración de la instancia.',
        pl: 'Nie można odczytać zapisanego hasła, prawdopodobnie zostało zaszyfrowane w innym systemie. Wprowadź hasło ponownie w ustawieniach instancji.',
        uk: 'Збережений пароль не вдається прочитати, ймовірно, його зашифровано на іншій системі. Введіть пароль знову в налаштуваннях екземпляра.',
        'zh-cn': '无法读取已保存的密码，可能是在另一个系统上加密的。请在实例设置中重新输入密码。',
    },
    tokenRejected: {
        en: 'InfluxDB rejects the token: {error}. Check the token and its permissions in the instance settings.',
        de: 'InfluxDB lehnt das Token ab: {error}. Prüfen Sie das Token und seine Berechtigungen in den Instanzeinstellungen.',
        ru: 'InfluxDB отклоняет токен: {error}. Проверьте токен и его права в настройках экземпляра.',
        pt: 'O InfluxDB rejeita o token: {error}. Verifique o token e as suas permissões nas definições da instância.',
        nl: 'InfluxDB weigert het token: {error}. Controleer het token en de rechten ervan bij de instellingen van de instantie.',
        fr: "InfluxDB refuse le jeton : {error}. Vérifiez le jeton et ses droits dans les paramètres de l'instance.",
        it: "InfluxDB rifiuta il token: {error}. Controllate il token e i suoi permessi nelle impostazioni dell'istanza.",
        es: 'InfluxDB rechaza el token: {error}. Compruebe el token y sus permisos en la configuración de la instancia.',
        pl: 'InfluxDB odrzuca token: {error}. Sprawdź token i jego uprawnienia w ustawieniach instancji.',
        uk: 'InfluxDB відхиляє токен: {error}. Перевірте токен і його права в налаштуваннях екземпляра.',
        'zh-cn': 'InfluxDB 拒绝了令牌：{error}。请在实例设置中检查令牌及其权限。',
    },
    passwordRejected: {
        en: 'InfluxDB rejects the user or the password: {error}. Check them in the instance settings.',
        de: 'InfluxDB lehnt den Benutzer oder das Passwort ab: {error}. Prüfen Sie beides in den Instanzeinstellungen.',
        ru: 'InfluxDB отклоняет пользователя или пароль: {error}. Проверьте их в настройках экземпляра.',
        pt: 'O InfluxDB rejeita o utilizador ou a palavra-passe: {error}. Verifique-os nas definições da instância.',
        nl: 'InfluxDB weigert de gebruiker of het wachtwoord: {error}. Controleer ze bij de instellingen van de instantie.',
        fr: "InfluxDB refuse l'utilisateur ou le mot de passe : {error}. Vérifiez-les dans les paramètres de l'instance.",
        it: "InfluxDB rifiuta l'utente o la password: {error}. Controllateli nelle impostazioni dell'istanza.",
        es: 'InfluxDB rechaza el usuario o la contraseña: {error}. Compruébelos en la configuración de la instancia.',
        pl: 'InfluxDB odrzuca użytkownika lub hasło: {error}. Sprawdź je w ustawieniach instancji.',
        uk: 'InfluxDB відхиляє користувача або пароль: {error}. Перевірте їх у налаштуваннях екземпляра.',
        'zh-cn': 'InfluxDB 拒绝了用户名或密码：{error}。请在实例设置中检查。',
    },
    bufferTitle: {
        en: 'Values waiting for InfluxDB',
        de: 'Werte, die auf InfluxDB warten',
        ru: 'Значения, ожидающие записи в InfluxDB',
        pt: 'Valores à espera do InfluxDB',
        nl: 'Waarden die op InfluxDB wachten',
        fr: "Valeurs en attente d'InfluxDB",
        it: 'Valori in attesa di InfluxDB',
        es: 'Valores a la espera de InfluxDB',
        pl: 'Wartości czekające na InfluxDB',
        uk: 'Значення, що чекають на запис в InfluxDB',
        'zh-cn': '等待写入 InfluxDB 的值',
    },
    buffer: {
        en: 'Since {since}, the values cannot be written to InfluxDB, {count} values wait in the buffer: {error}',
        de: 'Seit {since} können die Werte nicht in InfluxDB geschrieben werden, {count} Werte warten im Puffer: {error}',
        ru: 'С {since} значения не удаётся записать в InfluxDB, в буфере ожидают значений: {count}. Причина: {error}',
        pt: 'Desde {since}, os valores não podem ser escritos no InfluxDB, {count} valores aguardam no buffer: {error}',
        nl: 'Sinds {since} kunnen de waarden niet naar InfluxDB worden geschreven, {count} waarden wachten in de buffer: {error}',
        fr: 'Depuis {since}, les valeurs ne peuvent pas être écrites dans InfluxDB, {count} valeurs attendent dans la mémoire tampon : {error}',
        it: 'Dal {since} i valori non possono essere scritti in InfluxDB, {count} valori attendono nel buffer: {error}',
        es: 'Desde {since}, los valores no se pueden escribir en InfluxDB, {count} valores esperan en el búfer: {error}',
        pl: 'Od {since} nie można zapisać wartości w InfluxDB, w buforze czekają wartości: {count}. Przyczyna: {error}',
        uk: 'З {since} значення не вдається записати в InfluxDB, у буфері чекають значень: {count}. Причина: {error}',
        'zh-cn': '自 {since} 起，无法将值写入 InfluxDB，缓冲区中有 {count} 个值在等待：{error}',
    },
    retentionTitle: {
        en: 'Retention periods that are not applied',
        de: 'Aufbewahrungsdauern, die nicht übernommen wurden',
        ru: 'Сроки хранения, которые не применены',
        pt: 'Períodos de retenção não aplicados',
        nl: 'Bewaartermijnen die niet zijn toegepast',
        fr: 'Durées de conservation non appliquées',
        it: 'Periodi di conservazione non applicati',
        es: 'Periodos de retención no aplicados',
        pl: 'Okresy przechowywania, które nie zostały zastosowane',
        uk: 'Терміни зберігання, які не застосовано',
        'zh-cn': '未生效的保留期限',
    },
    retention: {
        en: 'The retention of the settings could not be set for {db}: {error}. InfluxDB keeps the values as long as it did before.',
        de: 'Die Aufbewahrungsdauer aus den Einstellungen konnte für {db} nicht gesetzt werden: {error}. InfluxDB behält die Werte so lange wie bisher.',
        ru: 'Срок хранения из настроек не удалось установить для {db}: {error}. InfluxDB хранит значения так же долго, как раньше.',
        pt: 'O período de retenção das definições não pôde ser aplicado a {db}: {error}. O InfluxDB guarda os valores durante o mesmo tempo que antes.',
        nl: 'De bewaartermijn uit de instellingen kon niet worden ingesteld voor {db}: {error}. InfluxDB bewaart de waarden even lang als voorheen.',
        fr: "La durée de conservation des paramètres n'a pas pu être appliquée à {db} : {error}. InfluxDB conserve les valeurs aussi longtemps qu'avant.",
        it: 'Il periodo di conservazione delle impostazioni non ha potuto essere applicato a {db}: {error}. InfluxDB conserva i valori per lo stesso tempo di prima.',
        es: 'No se pudo aplicar el periodo de retención de la configuración a {db}: {error}. InfluxDB conserva los valores el mismo tiempo que antes.',
        pl: 'Nie udało się ustawić okresu przechowywania z ustawień dla {db}: {error}. InfluxDB przechowuje wartości tak długo jak dotąd.',
        uk: 'Термін зберігання з налаштувань не вдалося встановити для {db}: {error}. InfluxDB зберігає значення так само довго, як раніше.',
        'zh-cn': '无法为 {db} 设置配置中的保留期限：{error}。InfluxDB 仍按之前的期限保存数值。',
    },
    typeConflictTitle: {
        en: 'Datapoints with a type conflict in InfluxDB',
        de: 'Datenpunkte mit Typkonflikt in InfluxDB',
        ru: 'Точки данных с конфликтом типов в InfluxDB',
        pt: 'Pontos de dados com conflito de tipo no InfluxDB',
        nl: 'Datapunten met een typeconflict in InfluxDB',
        fr: 'Points de données en conflit de type dans InfluxDB',
        it: 'Punti dati con conflitto di tipo in InfluxDB',
        es: 'Puntos de datos con conflicto de tipo en InfluxDB',
        pl: 'Punkty danych z konfliktem typów w InfluxDB',
        uk: 'Точки даних із конфліктом типів в InfluxDB',
        'zh-cn': 'InfluxDB 中存在类型冲突的数据点',
    },
    typeConflict: {
        en: 'InfluxDB refuses the values of {id}, because it already stores another type for it: {error}. Choose the storage type of the stored values in the logging settings of the state.',
        de: 'InfluxDB lehnt die Werte von {id} ab, weil dafür schon ein anderer Typ gespeichert ist: {error}. Wählen Sie den Speichertyp der gespeicherten Werte in den Logging-Einstellungen des Datenpunkts.',
        ru: 'InfluxDB отклоняет значения {id}, потому что для него уже хранится другой тип: {error}. Выберите тип хранения сохранённых значений в настройках записи точки данных.',
        pt: 'O InfluxDB recusa os valores de {id}, porque já guarda outro tipo para ele: {error}. Escolha o tipo de armazenamento dos valores guardados nas definições de registo do estado.',
        nl: 'InfluxDB weigert de waarden van {id}, omdat er al een ander type voor is opgeslagen: {error}. Kies het opslagtype van de opgeslagen waarden in de log-instellingen van het datapunt.',
        fr: "InfluxDB refuse les valeurs de {id}, car il stocke déjà un autre type pour lui : {error}. Choisissez le type de stockage des valeurs enregistrées dans les paramètres d'historique de l'état.",
        it: 'InfluxDB rifiuta i valori di {id}, perché per esso memorizza già un altro tipo: {error}. Scegliete il tipo di memorizzazione dei valori salvati nelle impostazioni di registrazione dello stato.',
        es: 'InfluxDB rechaza los valores de {id}, porque ya guarda otro tipo para él: {error}. Elija el tipo de almacenamiento de los valores guardados en la configuración de registro del estado.',
        pl: 'InfluxDB odrzuca wartości {id}, ponieważ przechowuje już dla niego inny typ: {error}. Wybierz typ przechowywania zapisanych wartości w ustawieniach rejestrowania stanu.',
        uk: 'InfluxDB відхиляє значення {id}, бо для нього вже зберігається інший тип: {error}. Виберіть тип зберігання збережених значень у налаштуваннях запису стану.',
        'zh-cn':
            'InfluxDB 拒绝了 {id} 的值，因为它已为其保存了另一种类型：{error}。请在该状态的记录设置中选择已存数值的存储类型。',
    },
};

/** The locale of a language of ioBroker */
function locale(lang: Languages): string {
    return lang === 'zh-cn' ? 'zh-CN' : lang;
}

/** A time in ms as date and time of the language, in the time zone of the system */
function formatTime(ts: number, lang: Languages): string {
    try {
        return new Date(ts).toLocaleString(locale(lang), { dateStyle: 'short', timeStyle: 'short' });
    } catch {
        return new Date(ts).toISOString();
    }
}

/** A count with the digit grouping of the language */
function formatCount(count: number, lang: Languages): string {
    try {
        return count.toLocaleString(locale(lang));
    } catch {
        return String(count);
    }
}

/** An error as one short line */
function shortError(error: string | undefined): string {
    const text = (error || '').replace(/\s+/g, ' ').trim() || '?';
    return text.length > MAX_ERROR ? `${text.substring(0, MAX_ERROR - 1)}…` : text;
}

/**
 * A text in all languages with its placeholders filled in
 *
 * @param texts the text with placeholders like `{count}`
 * @param values the plain values (strings as they are, numbers with digit grouping)
 * @param times the times in ms, as date and time of each language
 */
function fill(texts: Texts, values: Record<string, string | number>, times: Record<string, number> = {}): Texts {
    const result = {} as Texts;
    for (const lang of LANGUAGES) {
        result[lang] = texts[lang].replace(/\{(\w+)\}/g, (match, name: string) => {
            if (times[name] !== undefined) {
                return formatTime(times[name], lang);
            }
            const value = values[name];
            if (value === undefined) {
                return match;
            }
            return typeof value === 'number' ? formatCount(value, lang) : value;
        });
    }
    return result;
}

/**
 * The part of a "field type conflict" error of InfluxDB that tells the types, e.g. `is type string, already exists as
 * type float`; the whole error if it has no such part
 *
 * @param error the error of the write
 */
export function typeConflictText(error: string): string {
    const match = /is type \w+, already exists as type \w+/.exec(error);
    return match ? match[0] : error;
}

/** The settings of an object in admin */
function objectLink(id: string): string {
    return `#tab-objects/select/${encodeURIComponent(id)}`;
}

/**
 * The findings of the adapter now
 *
 * @param input what the adapter knows
 * @param now the current time, in ms
 */
export function healthFindings(input: HealthInput, now: number = Date.now()): HealthFinding[] {
    const findings: HealthFinding[] = [];
    // 1.x logs in with user and password, 2.x and 3.x with a token
    const password = input.dbversion === '1.x';
    if (input.login) {
        let message: Texts;
        if (input.login.problem === 'unreadable') {
            message = password ? TEXTS.passwordUnreadable : TEXTS.tokenUnreadable;
        } else {
            message = fill(password ? TEXTS.passwordRejected : TEXTS.tokenRejected, {
                error: shortError(input.login.error),
            });
        }
        // the settings of the instance: admin links there without a link
        findings.push({
            check: 'tokenInvalid',
            severity: 'error',
            lens: 'config',
            title: TEXTS.loginTitle,
            message,
        });
    }
    const buffer = input.buffer;
    if (buffer && buffer.count > 0 && now - buffer.since >= BUFFER_GRACE) {
        findings.push({
            check: 'bufferedValues',
            severity: 'warning',
            lens: 'running',
            title: TEXTS.bufferTitle,
            message: fill(
                TEXTS.buffer,
                { count: buffer.count, error: shortError(buffer.error) },
                { since: buffer.since },
            ),
        });
    }
    if (input.retentionError) {
        findings.push({
            check: 'retentionNotApplied',
            severity: 'warning',
            lens: 'config',
            title: TEXTS.retentionTitle,
            message: fill(TEXTS.retention, { db: input.dbname, error: shortError(input.retentionError) }),
        });
    }
    // the newest first: admin takes only the first findings
    const conflicts = [...input.typeConflicts].sort((a, b) => b.ts - a.ts);
    for (const { id, error } of conflicts) {
        if (findings.length >= MAX_FINDINGS) {
            break;
        }
        findings.push({
            check: 'typeConflicts',
            severity: 'warning',
            lens: 'config',
            subject: id,
            title: TEXTS.typeConflictTitle,
            message: fill(TEXTS.typeConflict, { id, error: shortError(error) }),
            link: objectLink(id),
        });
    }
    return findings;
}
