use std::sync::OnceLock;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TrayAction {
    ShowWindow,
    PauseAll,
    ResumeAll,
    Quit,
}

static TRAY_CALLBACK: OnceLock<Box<dyn Fn(TrayAction) + Send + Sync>> = OnceLock::new();

#[cfg(target_os = "windows")]
mod windows_impl {
    use super::*;
    use std::ptr;
    use std::sync::atomic::{AtomicIsize, Ordering};
    use std::thread;
    use windows_sys::Win32::Foundation::{
        CloseHandle, GetLastError, ERROR_ALREADY_EXISTS, HANDLE, HWND, LPARAM, LRESULT, POINT,
        WPARAM,
    };
    use windows_sys::Win32::System::Threading::CreateMutexW;
    use windows_sys::Win32::UI::Shell::{
        Shell_NotifyIconW, NIF_ICON, NIF_INFO, NIF_MESSAGE, NIF_TIP, NIIF_INFO, NIM_ADD,
        NIM_DELETE, NIM_MODIFY, NOTIFYICONDATAW,
    };
    use windows_sys::Win32::UI::WindowsAndMessaging::{
        AppendMenuW, CreatePopupMenu, CreateWindowExW, DefWindowProcW, DestroyMenu, DestroyWindow,
        DispatchMessageW, FindWindowW, GetCursorPos, GetMessageW, LoadIconW, PostMessageW,
        PostQuitMessage, RegisterClassW, SetForegroundWindow, TrackPopupMenu, TranslateMessage,
        IDI_APPLICATION, MF_GRAYED, MF_SEPARATOR, MF_STRING, MSG, TPM_RETURNCMD, TPM_RIGHTBUTTON,
        WM_APP, WM_CONTEXTMENU, WM_DESTROY, WM_LBUTTONDBLCLK, WM_LBUTTONUP, WM_RBUTTONUP,
        WNDCLASSW, WS_OVERLAPPEDWINDOW,
    };

    const WM_TRAYICON: u32 = WM_APP + 42;
    const WM_SHOW_WINDOW: u32 = WM_APP + 43;
    const WM_QUIT_TRAY: u32 = WM_APP + 44;
    const MENU_HEADER: usize = 0;
    const MENU_SHOW: usize = 101;
    const MENU_PAUSE_ALL: usize = 102;
    const MENU_RESUME_ALL: usize = 103;
    const MENU_QUIT: usize = 104;

    static TRAY_HWND: AtomicIsize = AtomicIsize::new(0);

    fn copy_wide_slice(dst: &mut [u16], text: &str) {
        let wide: Vec<u16> = text.encode_utf16().collect();
        let copy_len = wide.len().min(dst.len().saturating_sub(1));
        dst[..copy_len].copy_from_slice(&wide[..copy_len]);
        if copy_len < dst.len() {
            dst[copy_len] = 0;
        }
    }

    fn to_wide(s: &str) -> Vec<u16> {
        s.encode_utf16().chain(std::iter::once(0)).collect()
    }

    unsafe extern "system" fn tray_wnd_proc(
        hwnd: HWND,
        msg: u32,
        wparam: WPARAM,
        lparam: LPARAM,
    ) -> LRESULT {
        if msg == WM_TRAYICON {
            let event = lparam as u32;
            if event == WM_LBUTTONUP || event == WM_LBUTTONDBLCLK {
                if let Some(cb) = TRAY_CALLBACK.get() {
                    cb(TrayAction::ShowWindow);
                }
                return 0;
            } else if event == WM_RBUTTONUP || event == WM_CONTEXTMENU {
                SetForegroundWindow(hwnd);
                let menu = CreatePopupMenu();
                if !menu.is_null() {
                    let title = to_wide("FetchTrek Download Manager");
                    let show = to_wide("Show Window");
                    let pause = to_wide("Pause All Downloads");
                    let resume = to_wide("Resume All Downloads");
                    let quit = to_wide("Quit FetchTrek");

                    AppendMenuW(menu, MF_STRING | MF_GRAYED, MENU_HEADER, title.as_ptr());
                    AppendMenuW(menu, MF_SEPARATOR, 0, ptr::null());
                    AppendMenuW(menu, MF_STRING, MENU_SHOW, show.as_ptr());
                    AppendMenuW(menu, MF_STRING, MENU_PAUSE_ALL, pause.as_ptr());
                    AppendMenuW(menu, MF_STRING, MENU_RESUME_ALL, resume.as_ptr());
                    AppendMenuW(menu, MF_SEPARATOR, 0, ptr::null());
                    AppendMenuW(menu, MF_STRING, MENU_QUIT, quit.as_ptr());

                    let mut pt: POINT = std::mem::zeroed();
                    GetCursorPos(&mut pt);

                    let selected = TrackPopupMenu(
                        menu,
                        TPM_RIGHTBUTTON | TPM_RETURNCMD,
                        pt.x,
                        pt.y,
                        0,
                        hwnd,
                        ptr::null(),
                    );
                    DestroyMenu(menu);

                    if let Some(cb) = TRAY_CALLBACK.get() {
                        match selected as usize {
                            MENU_SHOW => cb(TrayAction::ShowWindow),
                            MENU_PAUSE_ALL => cb(TrayAction::PauseAll),
                            MENU_RESUME_ALL => cb(TrayAction::ResumeAll),
                            MENU_QUIT => cb(TrayAction::Quit),
                            _ => {}
                        }
                    }
                }
                return 0;
            }
        } else if msg == WM_SHOW_WINDOW {
            if let Some(cb) = TRAY_CALLBACK.get() {
                cb(TrayAction::ShowWindow);
            }
            return 0;
        } else if msg == WM_QUIT_TRAY || msg == WM_DESTROY {
            PostQuitMessage(0);
            return 0;
        }

        DefWindowProcW(hwnd, msg, wparam, lparam)
    }

    pub struct SingleInstanceGuard(HANDLE);

    impl Drop for SingleInstanceGuard {
        fn drop(&mut self) {
            unsafe {
                if !self.0.is_null() {
                    CloseHandle(self.0);
                }
            }
        }
    }

    pub fn acquire_single_instance() -> Option<SingleInstanceGuard> {
        unsafe {
            let mutex_name = to_wide("Local\\FetchTrekUI_SingleInstance");
            let handle = CreateMutexW(ptr::null(), 0, mutex_name.as_ptr());
            if handle.is_null() {
                // Fail open if mutex creation fails so user isn't locked out
                return Some(SingleInstanceGuard(ptr::null_mut()));
            }
            if GetLastError() == ERROR_ALREADY_EXISTS {
                let class_name = to_wide("FetchTrekTrayWindowClass");
                let win_title = to_wide("FetchTrek Tray Window");
                let existing = FindWindowW(class_name.as_ptr(), win_title.as_ptr());
                if !existing.is_null() {
                    PostMessageW(existing, WM_SHOW_WINDOW, 0, 0);
                }
                CloseHandle(handle);
                return None;
            }
            Some(SingleInstanceGuard(handle))
        }
    }

    pub fn stop_tray_thread() {
        let raw_hwnd = TRAY_HWND.load(Ordering::Acquire);
        if raw_hwnd == 0 {
            return;
        }
        unsafe {
            PostMessageW(raw_hwnd as HWND, WM_QUIT_TRAY, 0, 0);
        }
        let deadline = std::time::Instant::now() + std::time::Duration::from_millis(200);
        while TRAY_HWND.load(Ordering::Acquire) != 0 && std::time::Instant::now() < deadline {
            thread::sleep(std::time::Duration::from_millis(10));
        }
    }

    pub fn start_tray_thread() {
        thread::Builder::new()
            .name("fetchtrek-tray".to_string())
            .spawn(move || unsafe {
                let class_name = to_wide("FetchTrekTrayWindowClass");
                let icon = LoadIconW(ptr::null_mut(), IDI_APPLICATION);

                let mut wc: WNDCLASSW = std::mem::zeroed();
                wc.lpfnWndProc = Some(tray_wnd_proc);
                wc.hInstance = ptr::null_mut();
                wc.lpszClassName = class_name.as_ptr();
                RegisterClassW(&wc);

                let title = to_wide("FetchTrek Tray Window");
                let hwnd = CreateWindowExW(
                    0,
                    class_name.as_ptr(),
                    title.as_ptr(),
                    WS_OVERLAPPEDWINDOW,
                    0,
                    0,
                    0,
                    0,
                    ptr::null_mut(),
                    ptr::null_mut(),
                    ptr::null_mut(),
                    ptr::null(),
                );

                if hwnd.is_null() {
                    return;
                }

                let mut nid: NOTIFYICONDATAW = std::mem::zeroed();
                nid.cbSize = std::mem::size_of::<NOTIFYICONDATAW>() as u32;
                nid.hWnd = hwnd;
                nid.uID = 1;
                nid.uFlags = NIF_MESSAGE | NIF_ICON | NIF_TIP;
                nid.uCallbackMessage = WM_TRAYICON;
                nid.hIcon = icon;

                let tip = "FetchTrek Download Manager";
                copy_wide_slice(&mut nid.szTip, tip);

                TRAY_HWND.store(hwnd as isize, Ordering::Release);
                Shell_NotifyIconW(NIM_ADD, &nid);

                let mut msg: MSG = std::mem::zeroed();
                while GetMessageW(&mut msg, ptr::null_mut(), 0, 0) > 0 {
                    TranslateMessage(&msg);
                    DispatchMessageW(&msg);
                }

                Shell_NotifyIconW(NIM_DELETE, &nid);
                DestroyWindow(hwnd);
                TRAY_HWND.store(0, Ordering::Release);
            })
            .expect("Failed to start tray thread");
    }

    pub fn notify_info(title: &str, body: &str) {
        let raw_hwnd = TRAY_HWND.load(Ordering::Acquire);
        if raw_hwnd == 0 {
            return;
        }
        unsafe {
            let mut nid: NOTIFYICONDATAW = std::mem::zeroed();
            nid.cbSize = std::mem::size_of::<NOTIFYICONDATAW>() as u32;
            nid.hWnd = raw_hwnd as HWND;
            nid.uID = 1;
            nid.uFlags = NIF_INFO;
            nid.dwInfoFlags = NIIF_INFO;
            copy_wide_slice(&mut nid.szInfoTitle, title);
            copy_wide_slice(&mut nid.szInfo, body);
            Shell_NotifyIconW(NIM_MODIFY, &nid);
        }
    }
}

pub fn init_tray<F>(on_action: F)
where
    F: Fn(TrayAction) + Send + Sync + 'static,
{
    let _ = TRAY_CALLBACK.set(Box::new(on_action));

    #[cfg(target_os = "windows")]
    {
        windows_impl::start_tray_thread();
    }
}

#[cfg(not(target_os = "windows"))]
pub struct SingleInstanceGuard;

#[cfg(target_os = "windows")]
pub use windows_impl::SingleInstanceGuard;

/// Acquires a single-instance UI lock, focusing an already-running UI window if present.
pub fn acquire_single_instance() -> Option<SingleInstanceGuard> {
    #[cfg(target_os = "windows")]
    {
        windows_impl::acquire_single_instance()
    }
    #[cfg(not(target_os = "windows"))]
    {
        Some(SingleInstanceGuard)
    }
}

/// Tears down the system tray icon and window cleanly before process exit.
pub fn shutdown_tray() {
    #[cfg(target_os = "windows")]
    {
        windows_impl::stop_tray_thread();
    }
}

/// Displays a native OS tray balloon notification when a download finishes.
pub fn show_completion_toast(title: &str, body: &str) {
    #[cfg(target_os = "windows")]
    {
        windows_impl::notify_info(title, body);
    }

    #[cfg(not(target_os = "windows"))]
    {
        let _ = (title, body);
    }
}
